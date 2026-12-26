package kafka

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/golang-queue/queue"
	"github.com/golang-queue/queue/core"
	"github.com/golang-queue/queue/job"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type mockMessage string

func (m mockMessage) Bytes() []byte {
	return []byte(m)
}

func setupKafkaContainer(t *testing.T) string {
	t.Helper()
	const (
		port   = "9092/tcp"
		script = "/tmp/start.sh"
	)
	var endpoint string

	kafkaC, err := testcontainers.Run(
		t.Context(), "apache/kafka:3.9.0",
		testcontainers.WithExposedPorts(port),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                          "1",
			"KAFKA_PROCESS_ROLES":                    "broker,controller",
			"KAFKA_LISTENERS":                        "PLAINTEXT://:9092,CONTROLLER://:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":        "CONTROLLER",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":   "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@localhost:9093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
		}),
		// Kafka has to advertise the mapped port, which is only known after the
		// container has started. So the container waits for a start script.
		testcontainers.WithEntrypoint("sh", "-c"),
		testcontainers.WithCmd("until [ -s "+script+" ]; do sleep 0.1; done; . "+script),
		testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{
				func(ctx context.Context, c testcontainers.Container) error {
					var err error
					if endpoint, err = c.PortEndpoint(ctx, port, ""); err != nil {
						return err
					}
					run := "export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://" + endpoint + "\nexec /etc/kafka/docker/run\n"
					if err := c.CopyToContainer(ctx, []byte(run), script, 0o644); err != nil {
						return err
					}
					return wait.ForLog("Kafka Server started").WaitUntilReady(ctx, c)
				},
			},
		}),
	)
	testcontainers.CleanupContainer(t, kafkaC)
	require.NoError(t, err)
	return endpoint
}

// newTopic creates a topic with two partitions.
func newTopic(t *testing.T, addr string) string {
	t.Helper()
	topic := fmt.Sprintf("test-%d", time.Now().UnixNano())

	conn, err := kafkago.DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.CreateTopics(kafkago.TopicConfig{
		Topic: topic, NumPartitions: 2, ReplicationFactor: 1,
	}))
	return topic
}

// newWorker returns a worker that sends the payload of its jobs to got.
func newWorker(addr, topic string, got chan<- string) *Worker {
	return NewWorker(
		WithAddr(addr),
		WithTopic(topic),
		WithPartition(1),
		WithGroup(topic),
		WithRunFunc(func(_ context.Context, m core.TaskMessage) error {
			got <- string(m.Payload())
			return nil
		}),
	)
}

func receive(t *testing.T, got <-chan string) string {
	t.Helper()
	select {
	case s := <-got:
		return s
	case <-time.After(30 * time.Second):
		require.FailNow(t, "no job received")
		return ""
	}
}

func TestWithKafka(t *testing.T) {
	addr := setupKafkaContainer(t)

	t.Run("reconnect and resume", func(t *testing.T) {
		topic := newTopic(t, addr)
		got := make(chan string, 10)

		w := newWorker(addr, topic, got)
		q := queue.NewPool(1, queue.WithWorker(w))
		require.NoError(t, q.Queue(mockMessage("first")))
		assert.Equal(t, "first", receive(t, got))

		// A connection closed in the meantime is replaced.
		require.NoError(t, w.conn.Close())
		require.NoError(t, q.Queue(mockMessage("second")))
		assert.Equal(t, "second", receive(t, got))
		q.Release()

		// A new worker resumes after the last job instead of replaying the topic.
		q = queue.NewPool(1, queue.WithWorker(newWorker(addr, topic, got)))
		defer q.Release()
		require.NoError(t, q.Queue(mockMessage("third")))
		assert.Equal(t, "third", receive(t, got))
	})

	t.Run("producer only", func(t *testing.T) {
		topic := newTopic(t, addr)
		got := make(chan string, 10)

		// The producers stay connected. If they joined the consumer group, they
		// would take partitions, and the consumer wouldn't get both jobs.
		for partition, message := range []string{"foo", "bar"} {
			producer, err := queue.NewQueue(queue.WithWorker(NewWorker(
				WithAddr(addr),
				WithTopic(topic),
				WithPartition(partition),
				WithGroup(topic),
			)))
			require.NoError(t, err)
			defer producer.Release()
			require.NoError(t, producer.Queue(mockMessage(message)))
		}

		consumer := queue.NewPool(1, queue.WithWorker(newWorker(addr, topic, got)))
		defer consumer.Release()
		assert.ElementsMatch(t, []string{"foo", "bar"}, []string{receive(t, got), receive(t, got)})
	})

	t.Run("skip invalid message", func(t *testing.T) {
		topic := newTopic(t, addr)
		got := make(chan string, 10)

		w := newWorker(addr, topic, got)
		w.mu.Lock()
		err := retryWrite(true, func() error {
			return w.write(kafkago.Message{Value: []byte("not json")})
		})
		w.mu.Unlock()
		require.NoError(t, err)

		q := queue.NewPool(1, queue.WithWorker(w))
		defer q.Release()
		require.NoError(t, q.Queue(mockMessage("valid")))
		assert.Equal(t, "valid", receive(t, got))
	})

	t.Run("job timeout", func(t *testing.T) {
		topic := newTopic(t, addr)
		done := make(chan error, 1)

		q := queue.NewPool(1, queue.WithWorker(NewWorker(
			WithAddr(addr),
			WithTopic(topic),
			WithGroup(topic),
			WithRunFunc(func(ctx context.Context, _ core.TaskMessage) error {
				<-ctx.Done()
				done <- ctx.Err()
				return ctx.Err()
			}),
		)))
		defer q.Release()
		require.NoError(t, q.Queue(mockMessage("foo"), job.AllowOption{
			Timeout: job.Time(20 * time.Millisecond),
		}))
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.DeadlineExceeded)
		case <-time.After(30 * time.Second):
			require.FailNow(t, "job did not time out")
		}
	})

	t.Run("shutdown", func(t *testing.T) {
		w := newWorker(addr, newTopic(t, addr), nil)
		require.NoError(t, w.Shutdown())
		assert.Equal(t, queue.ErrQueueShutdown, w.Shutdown())

		m := job.NewMessage(mockMessage("late"))
		assert.Equal(t, queue.ErrQueueShutdown, w.Queue(&m))
		_, err := w.Request()
		assert.Equal(t, queue.ErrQueueHasBeenClosed, err)
	})
}

func TestQueueTaskNotSupported(t *testing.T) {
	task := job.NewTask(func(context.Context) error { return nil })
	assert.ErrorIs(t, (&Worker{}).Queue(&task), errTaskNotSupported)
}

func TestRetryWrite(t *testing.T) {
	notLeader := fmt.Errorf("write: %w", kafkago.NotLeaderForPartition)
	tests := []struct {
		name   string
		reused bool
		errs   []error // results of the consecutive writes
		want   error
	}{
		{"success", true, []error{nil}, nil},
		{"leader not ready", false, []error{notLeader, kafkago.LeaderNotAvailable, nil}, nil},
		{
			"no leader",
			false,
			[]error{notLeader, notLeader, notLeader, notLeader, notLeader},
			notLeader,
		},
		{"stale connection", true, []error{io.EOF, nil}, nil},
		{"broken twice", true, []error{io.EOF, io.EOF}, io.EOF},
		{"new connection", false, []error{io.EOF}, io.EOF},
		{"rejected", true, []error{kafkago.MessageSizeTooLarge}, kafkago.MessageSizeTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			err := retryWrite(tt.reused, func() error {
				calls++
				return tt.errs[calls-1]
			})
			assert.Equal(t, tt.want, err)
			assert.Len(t, tt.errs, calls)
		})
	}
}
