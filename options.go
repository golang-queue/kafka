package kafka

import (
	"context"

	"github.com/golang-queue/queue"
	"github.com/golang-queue/queue/core"
	"github.com/segmentio/kafka-go/compress"
)

// Option for queue system
type Option func(*options)

const defaultName = "golang-queue"

type options struct {
	runFunc     func(context.Context, core.TaskMessage) error
	logger      queue.Logger
	addr        string
	network     string
	topic       string
	group       string
	partition   int // partition that new jobs are written to
	compression compress.Codec
}

// WithAddr setup the broker address as "host" or "host:port", the default port is 9092
func WithAddr(addr string) Option {
	return func(w *options) {
		w.addr = addr
	}
}

// WithNetwork setup the network used to dial the broker, the default is "tcp"
func WithNetwork(network string) Option {
	return func(w *options) {
		w.network = network
	}
}

// WithTopic setup the Topic
func WithTopic(topic string) Option {
	return func(w *options) {
		w.topic = topic
	}
}

// WithPartition setup the partition that new jobs are written to. Jobs are
// consumed from all partitions of the topic.
func WithPartition(partition int) Option {
	return func(w *options) {
		w.partition = partition
	}
}

// WithGroup setup the Kafka consumer group. Workers of the same group share the
// jobs of the topic.
func WithGroup(name string) Option {
	return func(w *options) {
		w.group = name
	}
}

// WithCompress setup the compression codec for new jobs
func WithCompress(compress compress.Codec) Option {
	return func(w *options) {
		w.compression = compress
	}
}

// WithRunFunc setup the run func of queue
func WithRunFunc(fn func(context.Context, core.TaskMessage) error) Option {
	return func(w *options) {
		w.runFunc = fn
	}
}

// WithLogger set custom logger
func WithLogger(l queue.Logger) Option {
	return func(w *options) {
		w.logger = l
	}
}

func newOptions(opts ...Option) options {
	defaultOpts := options{
		addr:    "localhost:9092",
		network: "tcp",
		topic:   defaultName,
		group:   defaultName,
		logger:  queue.NewLogger(),
		runFunc: func(context.Context, core.TaskMessage) error {
			return nil
		},
	}

	// Loop through each option
	for _, opt := range opts {
		// Call the option giving the instantiated
		opt(&defaultOpts)
	}

	// An empty name would disable the consumer group and its stored offsets.
	if defaultOpts.group == "" {
		defaultOpts.group = defaultName
	}

	return defaultOpts
}
