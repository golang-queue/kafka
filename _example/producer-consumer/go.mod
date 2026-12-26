module example

go 1.26.10

replace github.com/golang-queue/kafka => ../../

require (
	github.com/appleboy/graceful v1.3.0
	github.com/golang-queue/kafka v0.0.0-00010101000000-000000000000
	github.com/golang-queue/queue v0.6.2
)

require (
	github.com/jpillora/backoff v1.0.0 // indirect
	github.com/klauspost/compress v1.18.7 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	github.com/segmentio/kafka-go v0.4.51 // indirect
)
