# kafka

[![Run Testing](https://github.com/golang-queue/kafka/actions/workflows/go.yml/badge.svg)](https://github.com/golang-queue/kafka/actions/workflows/go.yml)
[![codecov](https://codecov.io/gh/golang-queue/kafka/branch/main/graph/badge.svg)](https://codecov.io/gh/golang-queue/kafka)
[![Trivy Security Scan](https://github.com/golang-queue/kafka/actions/workflows/security.yml/badge.svg)](https://github.com/golang-queue/kafka/actions/workflows/security.yml)

[Kafka](https://kafka.apache.org/) as backend for [Queue Package](https://github.com/golang-queue/queue), based on the [Go Kafka client library](https://github.com/segmentio/kafka-go).

## Examples

- [worker](./_example/worker): queue and process jobs in one process
- [producer-consumer](./_example/producer-consumer): queue and process jobs in separate processes

## Notes

- Workers with the same `WithGroup` name share the jobs of the topic.
- `WithPartition` only selects the partition that new jobs are written to. Jobs are consumed from all partitions.
- A job is marked as consumed when a worker receives it, not when it finishes. A job that is running when the process crashes is not run again.
- To only queue jobs, create the queue with `queue.NewQueue` and don't call `Start`. `queue.NewPool(0)` starts one worker per CPU, which takes jobs from the real consumers.
- `QueueTask` is not supported, because a Go function can't be sent through Kafka.

## Testing

The tests start Kafka with [Testcontainers](https://golang.testcontainers.org/) and need a running Docker daemon:

```sh
make test
```
