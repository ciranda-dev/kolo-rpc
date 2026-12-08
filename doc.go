// Package kolorpc lets a program in any language drive a Kolo node that runs on its own.
//
// The calls are a protobuf schema (proto/kolo/v1/node.proto): the node's identity, joining and leaving topics,
// connecting to a key, the connected peers, a stream of events, and byte streams to and from peers. A Server
// answers them with the Connect protocol over cleartext HTTP/2 on a kolo-ipc socket, which only the node's user
// can open. Clients are generated from the schema; NewClient is the Go one, and the JavaScript one is the
// @ciranda-dev/kolo/rpc entry of the JavaScript package in kolo-ffi.
//
// Experimental: the API may change before v1.0.0.
package kolorpc
