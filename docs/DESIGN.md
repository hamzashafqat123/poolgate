# PoolGate design notes

## The problem

Every PostgreSQL connection is a process on the server. A few dozen busy ones are fine, and hundreds are not. But web applications hold hundreds of connections and use each only for short moments.

A pooler sits in between: many cheap client connections, few server connections. A server connection has a memory, though: a transaction, settings, temporary tables, prepared statements, locks, and replies that are still on their way. The hard part is to lend it out without any of that reaching the next client.

## The approach

| Part | File | Job |
|---|---|---|
| Ledger | `Core/ReplyLedger.cs` | What the server still owes. Decides whether a connection is free. |
| Statements | `Core/PreparedStatements.cs` | Remembers Parse messages, so they can be sent again. |
| Login | `Core/Scram.cs` | SCRAM-SHA-256, both sides. |
| Session | `Proxy/ClientSession.cs` | One client: two loops, one for each direction. |
| Pool | `Proxy/ServerPool.cs` | At most N connections, a fair queue, cleaning, limits on age. |
| Server | `Proxy/ServerConnection.cs` | Login to PostgreSQL, cancel, reset, close. |
| Listener | `Proxy/ProxyServer.cs` | Startup packets, passwords, cancel requests, shutdown. |

`PoolGate.Core` does no I/O and has no dependencies. Start with `ReplyLedger.cs`, then `TryRelease` in `ClientSession.cs`.

## One transaction

```mermaid
sequenceDiagram
    participant A as Client A
    participant G as PoolGate
    participant P as PostgreSQL connection
    participant B as Client B
    A->>G: BEGIN
    Note over G: A gets a connection.<br/>Ledger: 1 owed
    G->>P: BEGIN
    P-->>A: ReadyForQuery (T)
    B->>G: SELECT ...
    Note over G: B waits in the queue
    A->>G: INSERT, COMMIT (pipelined)
    Note over G: Ledger: 2 owed
    G->>P: INSERT, COMMIT
    P-->>A: ReadyForQuery (T), 1 owed
    P-->>G: ReadyForQuery (I), 0 owed
    Note over G: nothing owed, no transaction,<br/>A is not sending: release
    G-->>A: ReadyForQuery (I)
    G->>P: DISCARD ALL
    P-->>G: DISCARD ALL, ReadyForQuery (I)
    G->>P: SELECT ... (from B)
    P-->>B: rows, ReadyForQuery (I)
```

## State

Everything is in memory; there is nothing to recover after a restart.

- **Per client:** an 8 KB read buffer, a 16 KB send buffer, the ledger (at most about 4,096 entries), its Parse messages (at most 4 MB) and its startup settings.
- **Per server connection:** a 16 KB read buffer.
- **Per pool:** the list of connections, the queue, and the login greeting for each set of startup settings (at most 200).

A message is never collected as a whole, except Parse, which is kept. PoolGate reads the next piece of a result only after the client has taken the last one. A slow client therefore stops PostgreSQL from sending, through the normal flow control of TCP.

## What happens when

| Event | Behaviour |
|---|---|
| No connection is free | The request waits in line. After 30 s: `ERROR 53300`, and the client stays connected. |
| PostgreSQL is down | New attempts after 50 ms to 1 s. Requests wait up to the same limit, then `ERROR 57P03` with the reason. |
| A server connection is lost during a request | `FATAL 08006`: the request may or may not have been carried out. PoolGate never sends a request twice. |
| An idle server connection was closed by PostgreSQL | Noticed before it is used, and replaced. |
| A client vanishes | See [ADR 4](adr/0004-leaving-is-the-hard-part.md). |
| Cancel request while waiting in the queue | The client leaves the queue with `ERROR 57014`. |
| A client sends a broken message | `FATAL`, and only its own connection ends. A server connection with half a message in it is closed. |
| Ctrl+C or SIGTERM | No new clients. Idle ones get `FATAL 57P01`. Running transactions may finish for up to 30 s. |

## What transaction mode breaks

These need `"Mode": "Session"`. They end with the transaction, because the connection is reset:

| Feature | In transaction mode |
|---|---|
| `SET`, `set_config(..., false)` | Undone at the end of the transaction. The driver is told through `ParameterStatus`. Use `SET LOCAL`. |
| `LISTEN` | Ends at once. `NOTIFY` works. |
| Session advisory locks | Released. Use `pg_advisory_xact_lock`. |
| Temporary tables | Dropped. Fine inside one transaction. |
| `WITH HOLD` cursors | Closed. |
| `PREPARE` as SQL text | Gone. Prepared statements of the driver work ([ADR 2](adr/0002-prepared-statements-are-prepared-again.md)). |
| `currval`, `lastval` | Forgotten. Use `RETURNING`. |

Settings from the startup packet (`application_name`, `TimeZone`, `search_path` and so on) do work. PoolGate applies them again in each transaction, which costs one more round trip if they differ from the defaults of the server.

## Trade-offs

- **Safety over speed.** The reset after each transaction costs more than half of the rate of very small queries. See the benchmark in the README.
- **Order over throughput.** The queue is strictly first come, first served, also if a later request could be faster.
- **One role per pool.** This gives the best sharing, but PostgreSQL cannot tell the clients apart.

## Limits

- No TLS on either side, no replication protocol, no Unix sockets, no startup parameter `options`.
- `DISCARD ALL` does not clear everything: the seed of `random()`, loaded libraries, and what an extension or a procedural language keeps for itself, such as `dblink` connections or `%_SHARED` in PL/Perl.
- A client that is idle in a transaction, or that does not read its result, keeps a server connection. Set `idle_in_transaction_session_timeout` for the role.
- PoolGate is one process. If it stops, all clients lose their connection.
- PostgreSQL drops the unnamed statement at each simple query. PoolGate keeps it.
- In session mode, `RESET` goes back to the defaults of the server, and not to the settings in the client's startup packet.
- COPY with a Sync before the end of the data works only in session mode.

## At 100 times the scale

- Several PoolGate processes behind a TCP load balancer. A cancel request can then arrive at the wrong one, so the key has to name the process, and they pass it on to each other.
- Keep prepared statements on the server connections, with a reset that spares them. At high rates planning costs more than the network.
- Pools per role, with a limit over all of them, and priorities instead of one line.
- TLS, and users from PostgreSQL instead of a file.
