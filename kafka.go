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
	kafkaAPI "github.com/segmentio/kafka-go"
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
var errTaskNotSupported = errors.New("kafka: function tasks can't be queued, use Queue with a message")

// KafkaConsumer reads jobs from the Kafka broker and hands them to the worker.
type KafkaConsumer struct {
	opts   options
	reader *kafkaAPI.Reader
	// tasks is unbuffered, so nothing is read ahead of what the queue requests.
	tasks  chan *job.Message
	ctx    context.Context
	cancel context.CancelFunc
}

type ConnWaitGroup struct {
	DialFunc func(context.Context, string, string) (net.Conn, error)
	sync.WaitGroup
}

// InitConsumer creates a consumer. Call GetData to start receiving messages.
func InitConsumer(opts ...Option) *KafkaConsumer {
	o := newOptions(opts...)
	ctx, cancel := context.WithCancel(context.Background())

	return &KafkaConsumer{
		opts:   o,
		tasks:  make(chan *job.Message),
		ctx:    ctx,
		cancel: cancel,
		reader: kafkaAPI.NewReader(kafkaAPI.ReaderConfig{
			Brokers: []string{o.addr},
			Topic:   o.topic,
			// The consumer group stores the committed offsets, so a restarted
			// worker resumes where it stopped instead of replaying the topic.
			// The group covers all partitions of the topic.
			GroupID:  o.queue,
			MinBytes: 1,
			MaxBytes: 10e6,
			MaxWait:  100 * time.Millisecond,
		}),
	}
}

// func newLocalClient(address string) (*kafkaAPI.Client, func()) {
// 	return newClient(kafkaAPI.TCP(address))
// }

// func newClient(addr net.Addr) (*kafkaAPI.Client, func()) {
// 	conns := &ktesting.ConnWaitGroup{
// 		DialFunc: (&net.Dialer{}).DialContext,
// 	}

// 	transport := &kafkaAPI.Transport{
// 		Dial:     conns.Dial,
// 		Resolver: kafkaAPI.NewBrokerResolver(nil),
// 	}

// 	client := &kafkaAPI.Client{
// 		Addr:      addr,
// 		Timeout:   5 * time.Second,
// 		Transport: transport,
// 	}

// 	return client, func() { transport.CloseIdleConnections(); conns.Wait() }
// }

// func newLocalClientAndTopic(address string, topic string, partition int) (*kafkaAPI.Client, func()) {
// 	//topic := makeTopic()
// 	client, shutdown := newLocalClientWithTopic(address, topic, partition)
// 	return client, shutdown
// }

// func newLocalClientWithTopic(address string, topic string, partitions int) (*kafkaAPI.Client, func()) {
// 	client, shutdown := newLocalClient(address)
// 	if err := clientCreateTopic(client, topic, partitions); err != nil {
// 		shutdown()
// 		panic(err)
// 	}
// 	return client, func() {
// 		client.DeleteTopics(context.Background(), &kafkaAPI.DeleteTopicsRequest{
// 			Topics: []string{topic},
// 		})
// 		shutdown()
// 	}
// }

// func clientCreateTopic(client *kafkaAPI.Client, topic string, partitions int) error {
// 	_, err := client.CreateTopics(context.Background(), &kafkaAPI.CreateTopicsRequest{
// 		Topics: []kafkaAPI.TopicConfig{{
// 			Topic:             topic,
// 			NumPartitions:     partitions,
// 			ReplicationFactor: 1,
// 		}},
// 	})
// 	if err != nil {
// 		return err
// 	}

// 	// Topic creation seems to be asynchronous. Metadata for the topic partition
// 	// layout in the cluster is available in the controller before being synced
// 	// with the other brokers, which causes "Error:[3] Unknown Topic Or Partition"
// 	// when sending requests to the partition leaders.
// 	//
// 	// This loop will wait up to 2 seconds polling the cluster until no errors
// 	// are returned.
// 	for i := 0; i < 20; i++ {
// 		r, err := client.Fetch(context.Background(), &kafkaAPI.FetchRequest{
// 			Topic:     topic,
// 			Partition: 0,
// 			Offset:    0,
// 		})
// 		if err == nil && r.Error == nil {
// 			break
// 		}
// 		time.Sleep(100 * time.Millisecond)
// 	}

// 	return nil
// }

// encodeMessage serializes a job for the wire. job.Message.Bytes can't be used
// here: it exposes the raw memory of the struct, whose pointers mean nothing to
// another process.
func encodeMessage(task core.QueuedMessage) ([]byte, error) {
	m, ok := task.(*job.Message)
	if !ok {
		msg := job.NewMessage(task)
		m = &msg
	}
	if m.Task != nil {
		return nil, errTaskNotSupported
	}

	wire := *m
	wire.Data = nil // raw struct memory, see above
	return json.Marshal(&wire)
}

// decodeMessage restores a job written by encodeMessage.
func decodeMessage(value []byte) (*job.Message, error) {
	m := &job.Message{}
	if err := json.Unmarshal(value, m); err != nil {
		return nil, err
	}
	// The queue calls job.Decode on Bytes(), so Data has to be populated.
	m.Encode()
	return m, nil
}

// GetData receives messages from Kafka and passes them to the queue. It blocks
// until the consumer is stopped.
func (kafkaConsumer *KafkaConsumer) GetData() {
	// A closed channel tells Request that no more tasks will arrive.
	defer close(kafkaConsumer.tasks)
	defer func() {
		if err := kafkaConsumer.reader.Close(); err != nil {
			kafkaConsumer.opts.logger.Error("can't close kafka reader: ", err)
		}
	}()

	for {
		res, err := kafkaConsumer.reader.FetchMessage(kafkaConsumer.ctx)
		if err != nil {
			if kafkaConsumer.ctx.Err() != nil || errors.Is(err, io.EOF) {
				return
			}
			kafkaConsumer.opts.logger.Error("can't read from kafka: ", err)
			select {
			case <-time.After(readRetryDelay):
				continue
			case <-kafkaConsumer.ctx.Done():
				return
			}
		}

		m, err := decodeMessage(res.Value)
		if err != nil {
			// Commit it anyway, otherwise it would be delivered forever.
			kafkaConsumer.opts.logger.Errorf("skip invalid message at partition %d offset %d: %v",
				res.Partition, res.Offset, err)
		} else {
			select {
			case kafkaConsumer.tasks <- m:
			case <-kafkaConsumer.ctx.Done():
				// Not committed: the message is delivered again after a restart.
				return
			}
		}
		kafkaConsumer.commit(res)
	}
}

// commit marks the message as consumed. It doesn't use the consumer's context,
// so a message handed over right before a shutdown is still committed.
func (kafkaConsumer *KafkaConsumer) commit(msg kafkaAPI.Message) {
	ctx, cancel := context.WithTimeout(context.Background(), ioTimeout)
	defer cancel()
	if err := kafkaConsumer.reader.CommitMessages(ctx, msg); err != nil {
		kafkaConsumer.opts.logger.Error("can't commit kafka offset: ", err)
	}
}

// Worker is the Kafka backend for the queue.
type Worker struct {
	stopFlag int32
	opts     options

	mu   sync.Mutex     // guards conn
	conn *kafkaAPI.Conn // connection to the partition leader, nil if broken

	kafkaConsumer *KafkaConsumer
	consumerDone  chan struct{} // closed when GetData has returned
}

// NewWorker connects to Kafka and starts consuming in the background.
func NewWorker(opts ...Option) *Worker {
	w := &Worker{
		opts:         newOptions(opts...),
		consumerDone: make(chan struct{}),
	}

	var err error
	if w.conn, err = w.dial(); err != nil {
		// Loggers may return from Fatal. Queue then dials again on demand.
		w.opts.logger.Fatal("can't connect kafka: ", err)
	}

	w.kafkaConsumer = InitConsumer(opts...)
	go func() {
		defer close(w.consumerDone)
		w.kafkaConsumer.GetData()
	}()

	return w
}

// dial connects to the leader of the configured partition.
func (w *Worker) dial() (*kafkaAPI.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ioTimeout)
	defer cancel()

	// Don't set a Resolver: kafka-go would then dial only the first address of
	// the host, e.g. [::1] for localhost, without falling back to the others.
	return (&kafkaAPI.Dialer{}).DialLeader(ctx, w.opts.network, w.opts.addr, w.opts.topic, w.opts.partition)
}

// Run start the worker
func (w *Worker) Run(ctx context.Context, task core.QueuedMessage) error {
	return w.opts.runFunc(ctx, task)
}

// Shutdown stops the consumer and closes the connections to Kafka.
func (w *Worker) Shutdown() error {
	if !atomic.CompareAndSwapInt32(&w.stopFlag, 0, 1) {
		return queue.ErrQueueShutdown
	}

	w.kafkaConsumer.cancel()
	<-w.consumerDone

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
func (w *Worker) Queue(task core.QueuedMessage) error {
	value, err := encodeMessage(task)
	if err != nil {
		return err
	}
	msg := kafkaAPI.Message{
		Time:  time.Now().Truncate(time.Millisecond),
		Value: value,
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
func (w *Worker) write(msg kafkaAPI.Message) (err error) {
	// Checked under the lock, so that no connection is opened after Shutdown.
	if atomic.LoadInt32(&w.stopFlag) == 1 {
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
	return errors.Is(err, kafkaAPI.NotLeaderForPartition) || errors.Is(err, kafkaAPI.LeaderNotAvailable)
}

// isStaleConn reports whether a write failed because of the connection, and not
// because the broker rejected the message or was too slow to answer.
func isStaleConn(err error) bool {
	if _, ok := errors.AsType[kafkaAPI.Error](err); ok {
		return false
	}
	netErr, ok := errors.AsType[net.Error](err)
	return !ok || !netErr.Timeout()
}

// Request returns the next task. The goroutines started by the queue call it
// whenever a worker is free.
func (w *Worker) Request() (core.QueuedMessage, error) {
	timer := time.NewTimer(requestTimeout)
	defer timer.Stop()

	select {
	case task, ok := <-w.kafkaConsumer.tasks:
		if !ok {
			return nil, queue.ErrQueueHasBeenClosed
		}
		return task, nil
	case <-timer.C:
		return nil, queue.ErrNoTaskInQueue
	}
}
