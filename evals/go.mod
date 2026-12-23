module github.com/auenkr/temporal-rs/evals

go 1.27.4

require (
	github.com/google/uuid v1.6.0
	github.com/nexus-rpc/nexus-proto-annotations v0.1.0
	go.temporal.io/api v1.64.6-0.20261214192202-870a9983c75f
	go.temporal.io/sdk v1.51.0
	go.temporal.io/server v0.0.0
	google.golang.org/grpc v1.83.2
	google.golang.org/protobuf v1.36.12
)

// The pinned submodule. Its own testx replace is ignored here, so it is repeated.
replace (
	go.temporal.io/server => ../go
	go.temporal.io/testx => ../go/common/testx
)
