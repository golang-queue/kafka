package kafka

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/golang-queue/queue"
	"github.com/golang-queue/queue/core"
	"github.com/golang-queue/queue/job"
	kafkaAPI "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
)

type mockMessage string

func (m mockMessage) Bytes() []byte {
	return []byte(m)
}

// newTopic creates a topic with two partitions. It skips the test if no broker
// is configured.
func newTopic(t *testing.T) (addr, topic string) {
	t.Helper()
	addr = os.Getenv("KAFKA_ADDR")
	if addr == "" {
		t.Skip("KAFKA_ADDR is not set")
	}
	topic = fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())

	conn, err := kafkaAPI.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.CreateTopics(kafkaAPI.TopicConfig{
		Topic: topic, NumPartitions: 2, ReplicationFactor: 1,
	}); err != nil {
		t.Fatal(err)
	}
	return addr, topic
}

func startQueue(t *testing.T, addr, topic string, got chan<- string) (*Worker, *queue.Queue) {
	t.Helper()
	w := NewWorker(
		WithAddr(addr),
		WithPartition(1),
		WithTopic(topic),
		WithQueue(topic),
		WithRunFunc(func(_ context.Context, m core.QueuedMessage) error {
			got <- string(m.Bytes())
			return nil
		}),
	)
	q, err := queue.NewQueue(queue.WithWorker(w), queue.WithWorkerCount(1))
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	return w, q
}

func receive(t *testing.T, got <-chan string) string {
	t.Helper()
	select {
	case s := <-got:
		return s
	case <-time.After(30 * time.Second):
		t.Fatal("no job received")
		return ""
	}
}

func TestEncodeMessage(t *testing.T) {
	m := job.NewMessage(mockMessage("foo"), job.AllowOption{
		RetryCount: job.Int64(3),
		Timeout:    job.Time(5 * time.Second),
	})
	m.Encode()

	value, err := encodeMessage(&m)
	assert.NoError(t, err)
	got, err := decodeMessage(value)
	assert.NoError(t, err)

	// The queue decodes the job this way before running it.
	decoded := job.Decode(got.Bytes())
	assert.Equal(t, "foo", string(decoded.Payload))
	assert.Equal(t, int64(3), decoded.RetryCount)
	assert.Equal(t, 5*time.Second, decoded.Timeout)

	task := job.NewTask(func(context.Context) error { return nil })
	_, err = encodeMessage(&task)
	assert.ErrorIs(t, err, errTaskNotSupported)
}

func TestRetryWrite(t *testing.T) {
	notLeader := fmt.Errorf("write: %w", kafkaAPI.NotLeaderForPartition)
	tests := []struct {
		name   string
		reused bool
		errs   []error // results of the consecutive writes
		want   error
	}{
		{"success", true, []error{nil}, nil},
		{"leader not ready", false, []error{notLeader, kafkaAPI.LeaderNotAvailable, nil}, nil},
		{"no leader", false, []error{notLeader, notLeader, notLeader, notLeader, notLeader}, notLeader},
		{"stale connection", true, []error{io.EOF, nil}, nil},
		{"broken twice", true, []error{io.EOF, io.EOF}, io.EOF},
		{"new connection", false, []error{io.EOF}, io.EOF},
		{"rejected", true, []error{kafkaAPI.MessageSizeTooLarge}, kafkaAPI.MessageSizeTooLarge},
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
			assert.Equal(t, len(tt.errs), calls)
		})
	}
}

func TestWorker(t *testing.T) {
	addr, topic := newTopic(t)
	got := make(chan string, 10)

	w, q := startQueue(t, addr, topic, got)
	assert.NoError(t, q.Queue(mockMessage("first")))
	assert.Equal(t, "first", receive(t, got))

	// A connection closed in the meantime is replaced.
	assert.NoError(t, w.conn.Close())
	assert.NoError(t, q.Queue(mockMessage("second")))
	assert.Equal(t, "second", receive(t, got))

	q.Release()
	assert.Equal(t, queue.ErrQueueShutdown, w.Queue(mockMessage("late")))
	assert.Equal(t, queue.ErrQueueShutdown, w.Shutdown())

	// A new worker resumes after the last job instead of replaying the topic.
	_, q = startQueue(t, addr, topic, got)
	assert.NoError(t, q.Queue(mockMessage("third")))
	assert.Equal(t, "third", receive(t, got))
	q.Release()
}
