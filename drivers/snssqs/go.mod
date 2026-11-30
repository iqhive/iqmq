module github.com/iqhive/iqmq/drivers/snssqs

go 1.27.3

require (
	github.com/aws/aws-sdk-go-v2 v1.48.1
	github.com/aws/aws-sdk-go-v2/credentials v1.21.4
	github.com/aws/aws-sdk-go-v2/service/sns v1.48.1
	github.com/aws/aws-sdk-go-v2/service/sqs v1.53.1
	github.com/aws/smithy-go v1.28.10
	github.com/iqhive/iqmq v1.1.4
	github.com/iqhive/iqmq/drivers/sqs v1.1.4
	go.uber.org/goleak v1.3.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.13 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.13 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
)
