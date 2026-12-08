# kolo-rpc

A Kolo node driven from any language: a protobuf schema of its calls, served with the Connect protocol on a local socket.

[![status: experimental](https://img.shields.io/badge/status-experimental-orange)](#status)
[![license: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)
[![go: 1.26+](https://img.shields.io/badge/go-1.26%2B-00ADD8)](go.mod)

## What it is

The Kolo libraries are Go. A program in another language reaches them by running a Kolo node next to it and calling that node. kolo-rpc is that node's interface: [proto/kolo/v1/node.proto](proto/kolo/v1/node.proto) describes the calls (join and leave topics, connect to a key, list the peers, follow the events, open and accept byte streams to peers), and a `Server` answers them with the [Connect protocol](https://connectrpc.com/docs/protocol/) over cleartext HTTP/2 on a [kolo-ipc](https://github.com/ciranda-dev/kolo-ipc) socket, or a named pipe on Windows, which only the node's user can open. Clients are generated from the schema: the Go client is in this module, the JavaScript client is the `@ciranda-dev/kolo/rpc` entry of the one JavaScript package, in [kolo-ffi](https://github.com/ciranda-dev/kolo-ffi/tree/main/js), and any language with a Connect or gRPC generator can make its own.

Requests and replies are ordinary calls; `Events` is a server stream; `OpenStream` and `AcceptStream` stream bytes both ways. A call is cancelled by cancelling it in the client, and errors carry Connect codes (`INVALID_ARGUMENT`, `NOT_FOUND`, `ALREADY_EXISTS`, `UNAVAILABLE` and so on) with the node's message.

## Install

```sh
go install github.com/ciranda-dev/kolo-rpc/cmd/kolo-rpc@latest
go get github.com/ciranda-dev/kolo-rpc
```

## Quick start

Run a node, with its key in a new folder:

```sh
dir=$(mktemp -d)
kolo-rpc -socket "$dir/kolo.sock" -identity "$dir/node.key"
```

It joins the public network unless `-bootstrap` lists entry nodes (`host:port,...`) or `-no-bootstrap` keeps it off every network, so peers are reached only with `Connect`. It prints its key, its UDP address and its socket. The socket exists from the start, but the node answers on it only once it has joined the network, when it prints that line: a client that connects earlier waits until then, or until its own timeout.

On Windows, pass a named pipe with your domain and user name in it, joined by a `+`, which a user name cannot contain, so two users of one machine never share a name; in PowerShell:

```powershell
kolo-rpc -socket "\\.\pipe\kolo-$env:USERDOMAIN+$env:USERNAME" -identity "$env:LOCALAPPDATA\kolo\node.key"
```

Only your user can open that pipe, and it is what the JavaScript client on Node.js can reach. Any user can create a pipe name that is still free, and a server that took the name first learns which user connected to it, whatever the client. The Go client then refuses it when its owner or server is another user (kolo-ipc's `ErrNotOwner`); the JavaScript client cannot ask Windows that, so connect it only while your node runs: the node holds the name from its start, before it joins the network, and a node that finds the name taken stops with an error. A file path there is an `AF_UNIX` socket that takes its folder's access rules and that Node.js cannot open. In the Go and JavaScript examples below, pass that pipe name in place of the socket path.

From Go:

```go
c := kolorpc.NewClient(filepath.Join(dir, "kolo.sock"))
defer c.Close()
topic := sha256.Sum256([]byte("my app"))
if _, err := c.Join(ctx, &kolov1.JoinRequest{Topic: topic[:], Announce: true, Lookup: true}); err != nil {
	return err
}
events, err := c.Events(ctx, &kolov1.EventsRequest{})
if err != nil {
	return err
}
for events.Receive() {
	fmt.Println(events.Msg().GetEvent().GetKind())
}
```

From JavaScript (Node.js 22 or later), with `@ciranda-dev/kolo`, the one JavaScript package, which lives in [kolo-ffi](https://github.com/ciranda-dev/kolo-ffi/tree/main/js):

```js
import { connect } from "@ciranda-dev/kolo/rpc";

const node = connect(`${dir}/kolo.sock`);
const { publicKey } = await node.client.identity({});
for await (const { event } of node.client.events({})) console.log(event.kind);
node.close();
```

JavaScript has one package, `@ciranda-dev/kolo`. Its main entry runs Kolo inside the program, as a native addon, and suits most apps; `@ciranda-dev/kolo/rpc` drives a node like this one, for several programs that share one node or a program that must not load a native addon.

## API

| Symbol | What it does |
|---|---|
| `NodeService` | The calls, in [node.proto](proto/kolo/v1/node.proto); `gen/kolo/v1` holds the generated Go code. |
| `NewServer(swarm, cfg)` | A server for a swarm. It reads the swarm's events itself, so the application does not call `Next`. |
| `Server.Serve(ctx, l)` | Answers the clients of `l`, a `koloipc.Listener`, until `ctx` ends or the swarm closes. |
| `Config` | `MaxMessageBytes` (4 MiB), `EventBuffer` (64 events; a client that falls behind gets `RESOURCE_EXHAUSTED`). |
| `NewClient(path)` | The Go client on the socket at `path`. |

`OpenStream` sends the peer's key in its first message; `AcceptStream` waits for the next stream any peer opens and names the peer in its first reply. After that, data messages flow both ways, and closing the request side ends the stream's send side. A stream opened by a peer waits until a client accepts it.

## Formats

The schema is [proto/kolo/v1/node.proto](proto/kolo/v1/node.proto), package `kolo.v1`. Keys and topics are 32 bytes, addresses IPv4 `a.b.c.d:port`. On the socket, the kolo-ipc version byte comes first, then HTTP/2 with prior knowledge (no TLS, no upgrade). The Connect protocol and the gRPC protocol are both served.

## Generate

The Go code is generated with [buf](https://buf.build) from `buf.gen.yaml`, with `protoc-gen-go` and `protoc-gen-connect-go`; the JavaScript code is generated from this schema in kolo-ffi (`npm run generate` in its `js/` folder). The generators are pinned in `go.mod` (`tool` directives) and buf in `package.json`, so no command carries a version:

```sh
npm ci
npx buf lint && npx buf generate
```

## Documentation

- [Limits](docs/limits.md): every bound with its value and reason.
- [Kolo documentation](https://docs.kolo.ciranda.dev/libraries/kolo-rpc/): the same in English, Spanish and Portuguese, with the rest of the stack.

## Status

Experimental. The API and the schema may change before v1.0.0. The JavaScript client runs on Node.js; the Bare runtime has no HTTP/2 client that takes a local socket yet.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE) or the [MIT license](LICENSE-MIT), at your option.
