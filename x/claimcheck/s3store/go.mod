// The S3-compatible claim-check store is its own module so that the root
// module stays stdlib-only: x/claimcheck defines the Store interface, the
// reference and the file and memory stores with no dependencies at all, and
// only this module links the AWS SDK.
module github.com/iqhive/iqmq/x/claimcheck/s3store

go 1.27.3

require (
	github.com/aws/aws-sdk-go-v2 v1.48.1
	github.com/aws/aws-sdk-go-v2/credentials v1.21.4
	github.com/aws/aws-sdk-go-v2/service/s3 v1.116.1
	github.com/aws/smithy-go v1.28.10
	github.com/iqhive/iqmq v1.1.4
)

require (
	github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream v1.7.28 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.13 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.13 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.13 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.26 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/checksum v1.11.14 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.13 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/s3shared v1.20.13 // indirect
)
