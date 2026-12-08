module github.com/ciranda-dev/kolo-rpc

go 1.26.0

require (
	connectrpc.com/connect v1.21.1
	github.com/ciranda-dev/kolo-dht v0.1.1
	github.com/ciranda-dev/kolo-id v0.1.0
	github.com/ciranda-dev/kolo-ipc v0.1.0
	github.com/ciranda-dev/kolo-swarm v0.1.1
	github.com/ciranda-dev/kolo-transport v0.1.1
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/Microsoft/go-winio v0.6.4 // indirect
	github.com/ciranda-dev/kolo-codec v0.1.0 // indirect
	github.com/ciranda-dev/kolo-relay v0.1.1 // indirect
	github.com/ciranda-dev/kolo-secure v0.1.1 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/time v0.16.0 // indirect
)

tool (
	connectrpc.com/connect/cmd/protoc-gen-connect-go
	google.golang.org/protobuf/cmd/protoc-gen-go
)
