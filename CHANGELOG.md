# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-08

### Added

- `proto/kolo/v1/node.proto`: the `NodeService` schema: `Identity`, `Join`, `Leave`, `Connect`, `Peers`, `Events`
  (server streaming), and `OpenStream` and `AcceptStream` (byte streams to and from peers, both ways).
- `Server`: answers `NodeService` for a `koloswarm.Swarm` with the Connect protocol over cleartext HTTP/2 on a
  kolo-ipc socket, with limits on message size (4 MiB) and on the events queued for one call (64).
- `NewClient`: the Go client, generated from the schema, on a kolo-ipc socket. On Windows it refuses a pipe whose
  owner or server is another user (kolo-ipc's `ErrNotOwner`), as the README explains.
- `cmd/kolo-rpc`: a node as a command, serving the calls on a socket that it holds from its start, before it joins
  the network, and answers on once it has joined. Its `-socket` help names a pipe per user for Windows. Stopping it
  during its bootstrap is a clean exit.

### Changed

- The JavaScript client moved to kolo-ffi, as the `@ciranda-dev/kolo/rpc` entry of the one JavaScript package
  `@ciranda-dev/kolo`; this repository keeps the Go server, the Go client, the command and the schema.
