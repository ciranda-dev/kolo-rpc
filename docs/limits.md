# Limits

Every bound of kolo-rpc, with the reason for it.

| Limit | Value | Why |
|---|---|---|
| `Config.MaxMessageBytes` | 4 MiB for one message a client sends | Memory: a client cannot make the node hold an unbounded message |
| `Config.EventBuffer` | 64 events queued for one `Events` call; a client further behind gets `RESOURCE_EXHAUSTED` | Memory: a slow client cannot make the node queue events without end |
| Keys, topics | 32 bytes | Protocol: Kolo's key and topic size |
| Addresses | IPv4 `a.b.c.d:port` | Protocol: kolo-dht and kolo-swarm speak IPv4 |
| Socket | a kolo-ipc socket or, on Windows, a named pipe: see [kolo-ipc's limits](https://github.com/ciranda-dev/kolo-ipc/blob/main/docs/limits.md) | Security: only the node's user can open it |
| `cmd/kolo-rpc` bootstrap | 30 s; the socket is held from the start and answers once the node has joined | Security: no other user can take the socket's name while the node bootstraps |

The [Kolo documentation](https://docs.kolo.ciranda.dev/libraries/kolo-rpc/) has the same limits with examples.
