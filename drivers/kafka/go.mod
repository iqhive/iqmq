module github.com/iqhive/iqmq/drivers/kafka

go 1.27.3

require (
	github.com/iqhive/iqmq v1.1.6
	github.com/twmb/franz-go v1.22.5
	github.com/twmb/franz-go/pkg/kadm v1.20.1
	github.com/twmb/franz-go/pkg/kfake v0.0.0-20261022190701-123ec885bc97
	github.com/twmb/franz-go/pkg/kmsg v1.15.3
	go.uber.org/goleak v1.3.0
)

require (
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/stretchr/testify v1.12.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
)
