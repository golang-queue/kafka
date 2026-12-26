package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-queue/queue"
	"github.com/golang-queue/queue/core"
	"github.com/golang-queue/queue/job"
	kafkago "github.com/segmentio/kafka-go"
)

var _ core.Worker = (*Worker)(nil)

const (
	// ioTimeout bounds every single dial, write and offset commit.
	ioTimeout = 10 * time.Second
	// requestTimeout is how long Request waits before reporting an empty queue.
	requestTimeout = time.Second
	// readRetryDelay is the pause between two failed reads.
	readRetryDelay = time.Second
	// maxWriteAttempts and leaderRetryDelay bound the wait for a partition leader:
	// the delay doubles after every attempt, about 1.5 seconds in total.
	maxWriteAttempts = 5
	leaderRetryDelay = 100 * time.Millisecond
)

// errTaskNotSupported is returned for jobs created by queue.QueueTask: a Go
// function can't be sent to another process through Kafka.
var errTaskNotSupported = errors.New(
	"kafka: function tasks can't be queued, use Queue with a message",
)

// Worker for Kafka
type Worker struct {
	mu        sync.Mutex    // guards conn
	conn      *kafkago.Conn // connection to the partition leader, nil if broken
	tasks     chan *job.Message
	stopFlag  atomic.Int32
	startOnce sync.Once
	ctx       context.Context // canceled on shutdown
	cancel    context.CancelFunc
	exit      chan struct{} // closed when the consumer has stopped
	opts      options
}

// NewWorker connects to Kafka. Consuming starts with the first call of Request,
// so a process that only queues jobs doesn't join the consumer group.
func NewWorker(opts ...Option) *Worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &Worker{
		opts: newOptions(opts...),
		// Unbuffered, so nothing is read ahead of what the queue requests.
		tasks:  make(chan *job.Message),
		ctx:    ctx,
		cancel: cancel,
		exit:   make(chan struct{}),
	}

	var err error
	if w.conn, err = w.dial(); err != nil {
		// Loggers may return from Fatal. Queue then dials again on demand.
		w.opts.logger.Fatal("can't connect kafka: ", err)
	}

	return w
}

// dial connects to the leader of the configured partition.
func (w *Worker) dial() (*kafkago.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ioTimeout)
	defer cancel()

	// Don't set a Resolver: kafka-go would then dial only the first address of
	// the host, e.g. [::1] for localhost, without falling back to the others.
	return (&kafkago.Dialer{}).DialLeader(
		ctx,
		w.opts.network,
		w.opts.addr,
		w.opts.topic,
		w.opts.partition,
	)
}

func (w *Worker) startConsumer() {
	w.startOnce.Do(func() {
		reader := kafkago.NewReader(kafkago.ReaderConfig{
			Brokers: []string{w.opts.addr},
			Topic:   w.opts.topic,
			// The consumer group stores the committed offsets, so a restarted
			// worker resumes where it stopped instead of replaying the topic.
			// The group covers all partitions of the topic.
			GroupID:  w.opts.group,
			MinBytes: 1,
			MaxBytes: 10e6,
			MaxWait:  100 * time.Millisecond,
		})

		go w.fetchTask(reader)
	})
}

// fetchTask passes messages from Kafka to Request until the worker is stopped.
func (w *Worker) fetchTask(reader *kafkago.Reader) {
	defer close(w.exit)
	// A closed channel tells Request that no more tasks will arrive.
	defer close(w.tasks)
	defer func() {
		if err := reader.Close(); err != nil {
			w.opts.logger.Error("can't close kafka reader: ", err)
		}
	}()

	for {
		msg, err := reader.FetchMessage(w.ctx)
		if err != nil {
			if w.ctx.Err() != nil || errors.Is(err, io.EOF) {
				return
			}
			w.opts.logger.Error("can't read from kafka: ", err)
			select {
			case <-time.After(readRetryDelay):
				continue
			case <-w.ctx.Done():
				return
			}
		}

		var task job.Message
		if err := json.Unmarshal(msg.Value, &task); err != nil {
			// Commit it anyway, otherwise it would be delivered forever.
			w.opts.logger.Errorf("skip invalid message at partition %d offset %d: %v",
				msg.Partition, msg.Offset, err)
		} else {
			select {
			case w.tasks <- &task:
			case <-w.ctx.Done():
				// Not committed: the message is delivered again after a restart.
				return
			}
		}
		w.commit(reader, msg)
	}
}

// commit marks the message as consumed. It doesn't use the worker's context, so
// a message handed over right before a shutdown is still committed.
func (w *Worker) commit(reader *kafkago.Reader, msg kafkago.Message) {
	ctx, cancel := context.WithTimeout(context.Background(), ioTimeout)
	defer cancel()
	if err := reader.CommitMessages(ctx, msg); err != nil {
		w.opts.logger.Error("can't commit kafka offset: ", err)
	}
}

// Shutdown stops the consumer and closes the connections to Kafka.
func (w *Worker) Shutdown() error {
	if !w.stopFlag.CompareAndSwap(0, 1) {
		return queue.ErrQueueShutdown
	}

	w.cancel()
	// If the consumer was never started, make sure that it can't start anymore.
	w.startOnce.Do(func() {
		close(w.tasks)
		close(w.exit)
	})
	<-w.exit

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conn == nil {
		return nil
	}
	err := w.conn.Close()
	w.conn = nil
	return err
}

// Queue send notification to queue
func (w *Worker) Queue(task core.TaskMessage) error {
	if m, ok := task.(*job.Message); ok && m.Task != nil {
		return errTaskNotSupported
	}
	msg := kafkago.Message{
		Time:  time.Now().Truncate(time.Millisecond),
		Value: task.Bytes(),
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	return retryWrite(w.conn != nil, func() error { return w.write(msg) })
}

// retryWrite calls write again if the error is expected to go away on a new
// connection. reused tells whether the first call uses an existing connection.
func retryWrite(reused bool, write func() error) error {
	delay := leaderRetryDelay
	for attempt := 1; ; attempt++ {
		err := write()
		switch {
		case err == nil:
			return nil
		case isLeaderError(err) && attempt < maxWriteAttempts:
			// A new leader needs a moment to take over, also for a new topic.
			time.Sleep(delay)
			delay *= 2
		case reused && isStaleConn(err):
			// The broker closes idle connections, so try once more right away.
		default:
			return err
		}
		reused = false
	}
}

// write sends the message, dialing first if there is no usable connection.
// The caller must hold w.mu.
func (w *Worker) write(msg kafkago.Message) (err error) {
	// Checked under the lock, so that no connection is opened after Shutdown.
	if w.stopFlag.Load() == 1 {
		return queue.ErrQueueShutdown
	}

	if w.conn == nil {
		if w.conn, err = w.dial(); err != nil {
			w.conn = nil
			return err
		}
	}

	if err = w.conn.SetDeadline(time.Now().Add(ioTimeout)); err == nil {
		if w.opts.compression == nil {
			_, err = w.conn.WriteMessages(msg)
		} else {
			_, err = w.conn.WriteCompressedMessages(w.opts.compression, msg)
		}
	}
	if err != nil {
		// Never reuse a connection in an unknown state.
		_ = w.conn.Close()
		w.conn = nil
	}
	return err
}

// isLeaderError reports whether the partition has no leader yet or the leader
// has moved. The broker has not stored the message in this case.
func isLeaderError(err error) bool {
	return errors.Is(err, kafkago.NotLeaderForPartition) ||
		errors.Is(err, kafkago.LeaderNotAvailable)
}

// isStaleConn reports whether a write failed because of the connection, and not
// because the broker rejected the message or was too slow to answer.
func isStaleConn(err error) bool {
	if _, ok := errors.AsType[kafkago.Error](err); ok {
		return false
	}
	netErr, ok := errors.AsType[net.Error](err)
	return !ok || !netErr.Timeout()
}

// Run start the worker
func (w *Worker) Run(ctx context.Context, task core.TaskMessage) error {
	return w.opts.runFunc(ctx, task)
}

// Request a new task
func (w *Worker) Request() (core.TaskMessage, error) {
	w.startConsumer()

	select {
	case task, ok := <-w.tasks:
		if !ok {
			return nil, queue.ErrQueueHasBeenClosed
		}
		return task, nil
	case <-time.After(requestTimeout):
		return nil, queue.ErrNoTaskInQueue
	}
}
