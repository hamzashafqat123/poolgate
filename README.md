# PoolGate

A PostgreSQL connection pooler that speaks the real wire protocol, so hundreds of clients can share a few server connections without seeing anything of each other. C# / .NET 8.

[![CI](https://github.com/hamzashafqat123/poolgate/actions/workflows/ci.yml/badge.svg)](https://github.com/hamzashafqat123/poolgate/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-0e4f4a.svg)](LICENSE)

![Demo page: 180 clients share 4 connections](docs/screenshot.jpg)

This is a reference implementation for learning and discussion. It has not run in production; for that, use [PgBouncer](https://www.pgbouncer.org). See [Limits](#limits).

Author: Hamza Shafqat · https://hamza-shafqat.pages.dev

## What it does

- Accepts ordinary PostgreSQL clients and lends each one a server connection, for one transaction (transaction pooling) or until it disconnects (session pooling).
- Handles simple and extended queries, pipelining, COPY, errors, cancel requests and SCRAM-SHA-256 logins.
- Lets clients wait in a fair queue, with a time limit and a normal SQL error at the end of it.
- Cleans up after clients that vanish in the middle of a statement, a transaction or a message.
- Shows on a page and through an API who holds which connection.

**The guarantee:** there are never more than N server connections, and no client ever sees another client's rows, transaction, settings or replies. This also holds when clients vanish.

## Why it's interesting

- **It keeps exact account of what PostgreSQL still owes.** Every message is recorded before it is sent and crossed off when it is answered. A connection is free only when nothing is owed, no transaction is open and the client is not in the middle of sending. See [`ReplyLedger.cs`](src/PoolGate.Core/ReplyLedger.cs).
- **PostgreSQL itself is the reference in the tests.** Random pipelines run once directly and once through the pooler, and both must give the same replies.
- **A late cancel request cannot hit a stranger.** It names a connection and not a statement, so the next client has to wait until it has arrived.
- **Closing a socket does not end a statement.** A connection that is being closed keeps its place in the pool until PostgreSQL has let go. Otherwise N would only be a wish.
- **Prepared statements work in transaction mode.** PoolGate prepares them again, unseen, on whatever connection comes next.

## Architecture

```mermaid
flowchart LR
    C1[Client] --> S1
    C2[Client] --> S2
    C3[Client] --> S3
    subgraph PoolGate
        S1[Session + ledger]
        S2[Session + ledger]
        S3[Session + ledger]
        Q[Fair queue]
        R[Clean:<br/>roll back, DISCARD ALL]
    end
    S1 -- holds --> P1
    S2 -- waits --> Q
    S3 -- waits --> Q
    P1[(Connection 1)] -- "nothing owed,<br/>no transaction" --> R
    R --> Q
```

| Project | Role |
|---|---|
| `PoolGate.Core` | Ledger, prepared statements, message format, SCRAM. No I/O, no dependencies. |
| `PoolGate.Proxy` | Sockets, sessions, pool and queue. |
| `PoolGate.LocalPostgres` | Starts a real PostgreSQL 16 as a child process, for the demo, benchmark and local tests. |
| `PoolGate.Demo` | The host: proxy, admin API, demo page, demo clients and benchmark. |

The [design notes](docs/DESIGN.md) have a sequence diagram and a table of failures. The decisions: [when a connection may change hands](docs/adr/0001-when-a-connection-may-change-hands.md), [prepared statements](docs/adr/0002-prepared-statements-are-prepared-again.md), [passwords](docs/adr/0003-the-proxy-checks-passwords-itself.md), [clients that leave](docs/adr/0004-leaving-is-the-hard-part.md).

## What transaction mode breaks

A server connection is reset after every transaction. These things therefore end with the transaction: `SET` (use `SET LOCAL`), `LISTEN`, session advisory locks, temporary tables, `WITH HOLD` cursors, `PREPARE` as SQL text, and `currval`. If you need them, set `"Mode": "Session"`. [More detail](docs/DESIGN.md#what-transaction-mode-breaks).

## How I know it works

81 tests. Most run against a real PostgreSQL 16 through real sockets, with Npgsql or with a hand-written client that does what a good driver never does.

| Guarantee | Test |
|---|---|
| Never more than N connections, and everybody gets their own answers | 300 clients, 4 connections. A locked table holds all of them until 296 are waiting. PostgreSQL's own `pg_stat_activity` is asked all the time and never shows more than 4 |
| The limit holds when a connection cannot be ended | A statement that no cancel request reaches: its place stays taken, and the next client waits |
| Nothing is left for the next client | 13 kinds of traces (settings, temporary tables, prepared statements, locks, cursors, open and failed transactions and more), in both modes, after a goodbye and after a crash. The next client has the same server process and finds nothing |
| Clients may vanish at any point | One conversation, cut off after every single byte |
| Replies are counted correctly | 240 random pipelines with errors, transactions, COPY and prepared statements give the same replies as PostgreSQL alone. A fixed one is sent in pieces of 1 to 65,536 bytes |
| A cancel request stops only its own client | The request is held back until the statement has ended and another client waits for the same connection |
| A `SET` ends with its transaction | The next request arrives in the same packet that ends the last one, and still finds a clean connection |
| Slow clients do not fill the memory | 256 MB for a client that does not read. The bytes are counted between PostgreSQL and PoolGate, and the flow stops |
| PostgreSQL may crash | It is killed and started again. Clients that waited get their answer, and committed data is there |

**How stable are the tests?** The complete suite passed 10 times in a row on Linux (Ubuntu in WSL), and once on Windows with all cores kept busy by other programs. The 27 concurrency tests passed 12 times in a row on Windows, and 3 times with random pauses of up to 25 ms built into the proxy.

One failure on Windows is not explained. With an earlier version, the test that looks for traces got a new server connection once, where it expected the cleaned one. That is safe, because nothing was left behind, but I do not know why the old connection was closed. It did not happen again in more than 190 repeats of that test. PoolGate now logs a reason for every connection it closes.

**Breaking it on purpose.** `scripts/mutation-check.ps1` copies the source to a temporary folder, breaks one rule at a time and runs the tests that should notice:

| Broken rule | Caught by |
|---|---|
| Release at the first ReadyForQuery, whatever is still in the pipeline | `Two_pipelined_queries_are_settled_only_after_the_second_answer`, `Packets_of_every_size_give_the_same_replies` |
| Release although a transaction is open | `An_open_or_failed_transaction_is_not_settled`, `Nothing_is_left_for_the_next_client`, `Three_hundred_clients_share_four_connections_and_each_gets_its_own_answers` |
| No DISCARD ALL between two clients | `Nothing_is_left_for_the_next_client`, `Three_hundred_clients_share_four_connections_and_each_gets_its_own_answers` |
| A connection that could not be cleaned is used again | `A_connection_that_refuses_to_end_keeps_its_place` |
| A connection with half a message in it is used again * | `A_client_may_vanish_after_any_byte` |
| Release while the client is still sending a message * | `A_connection_is_not_released_in_the_middle_of_a_message` |
| A delayed release is skipped if the next request is already there | `A_delayed_release_is_not_skipped_when_the_next_request_is_already_there` |
| Do not wait for cancel requests before the next client | `A_late_cancel_request_does_not_hit_the_next_client`, `Cancelling_all_the_time_never_disturbs_the_neighbours` |
| The secret of a cancel request is not checked | `A_cancel_request_with_a_wrong_secret_does_nothing` |
| A Sync inside a COPY is counted as usual | `A_sync_in_the_middle_of_a_copy_cannot_be_counted`, `Broken_or_unsupported_messages_end_only_their_own_connection` |
| COPY data that comes too late counts as a request | `Random_pipelines_give_the_same_replies` |
| After an error, later messages of the batch still count | `After_an_error_everything_up_to_the_next_sync_is_ignored_also_when_it_is_sent_later` |
| One connection too many | `A_connection_that_refuses_to_end_keeps_its_place`, `Three_hundred_clients_share_four_connections_and_each_gets_its_own_answers` |
| The place is free before PostgreSQL has closed the connection | `A_connection_that_refuses_to_end_keeps_its_place` |
| Last come, first served | `First_come_first_served` |
| Idle connections are not checked before use | `A_client_whose_server_connection_is_killed_gets_the_reason_and_others_go_on` |
| Statements are not prepared again on another connection | `Npgsql_works_with_and_without_its_own_pool_and_automatic_preparing`, `Names_behave_as_on_one_connection`, `Statements_follow_the_client_to_another_connection`, `A_statement_is_never_shared_between_clients` |
| A statement whose batch failed is remembered | `Names_behave_as_on_one_connection` |
| The client is not told that its setting has ended | `The_client_is_told_when_its_setting_ends_with_the_transaction` |
| Replies are queued in memory for a slow client | `A_slow_reader_slows_PostgreSQL_down_and_does_not_fill_the_memory` |
| Any password is right | `Wrong_passwords_and_unknown_names_look_the_same` |

All 21 are caught. The two marked with * are caught because an answer never comes, and not by a wrong answer: PostgreSQL then waits for the rest of a message that was cut in half. A busy machine could look the same, so these were run three times, with the same result. The script marks such cases.

**What the tests found in my own code:**

- The test with 300 clients failed in one of about 15 runs: a client found its own `SET` from the transaction before. The last reply had arrived a moment before the sending side was finished, and the next request was faster than the delayed release, so the reset was skipped. No other client could see the setting. My first fix left a small gap, which I found by running the tests with artificial pauses in the proxy. A new test now forces the order.
- On Windows, PostgreSQL ends a cancel connection with a reset instead of a normal close. PoolGate took that for a failure and replaced good connections.
- When PoolGate was stopped, a client could lose the last reply, for example the one to its `COMMIT`, although PostgreSQL had committed. The artificial pauses showed this too. An idle client is now sent away only after its last reply is written.
- The answer to a newer protocol version had a wrong number in it, which the first version of the test had copied.

## Benchmark

```powershell
dotnet run -c Release --project src/PoolGate.Demo -- bench
```

Measured on 2026-12-28 on a laptop with an Intel Core i5-8250U (4 cores, 8 threads), 8 GB RAM and Windows 11. Clients, PoolGate and PostgreSQL 16 share this machine. **It was not idle:** other programs used about 60% of the processor before and after the run. Take the numbers as a rough comparison of the two columns, not as the limit of either. Pool size 8, 4 seconds per run, the middle one of 3 runs.

| Case | Direct | p50 | p99 | Through PoolGate | p50 | p99 |
|---|---|---|---|---|---|---|
| 1 client, `SELECT 1` | 4,652/s | 0.20 ms | 0.68 ms | 2,088/s | 0.42 ms | 1.48 ms |
| 8 clients, `SELECT 1` | 23,079/s | 0.22 ms | 2.44 ms | 8,895/s | 0.62 ms | 5.70 ms |
| 8 clients, prepared join | 9,439/s | 0.68 ms | 3.46 ms | 2,368/s | 2.85 ms | 10.61 ms |
| 8 clients, transaction with 5 statements | 3,602/s | 1.66 ms | 13.35 ms | 2,388/s | 2.80 ms | 12.24 ms |
| 8 clients, own `application_name` | 20,810/s | 0.28 ms | 2.32 ms | 6,422/s | 0.93 ms | 6.74 ms |
| 8 clients, new connection for each `SELECT 1` | 38/s | 197.87 ms | 400.13 ms | 640/s | 10.92 ms | 39.57 ms |
| 1 client, 32 MB result | 4.8/s | 199 ms | 292 ms | 6.0/s | 164 ms | 227 ms |
| 300 clients, `SELECT 1` | refused: too many connections | - | - | 8,888/s | 30.82 ms | 55.49 ms |

- **PoolGate is slower for clients that stay connected and send tiny queries.** It reaches 25% to 45% of the direct rate here. A large part of that is the `DISCARD ALL` after every transaction: in an earlier measurement with one client, on a quieter machine, `SELECT 1` followed by `DISCARD ALL` ran at 4,564/s and PoolGate at 4,281/s, where `SELECT 1` alone ran at about 7,500/s.
- **The prepared join loses the most**, because the reset also removes the statement, and PostgreSQL has to plan it again each time.
- **It pays off for short connections** (about 17 times as many here) and for more clients than PostgreSQL accepts.
- The 32 MB result is not really faster through a proxy. That difference is noise.

## Tech stack

C# 12, .NET 8 sockets, PostgreSQL 16, ASP.NET Core and Swagger for the admin API, Npgsql for the demo and the tests, xUnit, Docker, GitHub Actions. The proxy itself uses no PostgreSQL library.

## API overview

Swagger UI is at `/swagger`.

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/state` | Pools, server connections, clients, and who holds what |
| GET | `/health` | The process is up |
| GET | `/demo/state` | The same as `/api/state`, with PostgreSQL's own count and the results of the demo clients |
| PUT | `/demo/clients/{count}` | Set the number of demo clients, 0 to 400 |
| POST | `/demo/crash` | Eight clients vanish in the middle of a transaction |

## Run locally

Needs only the .NET 8 SDK. From this folder in PowerShell:

```powershell
dotnet run -c Release --project src/PoolGate.Demo
```

Open http://localhost:8210. The proxy listens on port **6410**. The first run downloads PostgreSQL 16 (about 150 MB unpacked) into `.postgres` in this folder and checks its checksum. The data is temporary. Stop with Ctrl+C, which also stops PostgreSQL. PostgreSQL refuses to run from an administrator terminal.

Any PostgreSQL client can connect while the demo runs:

```
Host=127.0.0.1;Port=6410;Username=demo;Password=local-demo-only;Database=shop
```

The settings are in [`appsettings.json`](src/PoolGate.Demo/appsettings.json) and can be changed through environment variables, as shown in [`.env.example`](.env.example).

| Setting of a pool | Default | |
|---|---|---|
| `Mode` | `Transaction` | or `Session` |
| `Size` | 10 | most server connections (the demo uses 4) |
| `WaitTimeout` | 30 s | longest time in the queue |
| `ServerLifetime`, `ServerIdleTimeout` | 1 h, 10 min | after this a connection is replaced or closed |
| `CleanupTimeout` | 10 s | longest time for cleaning up after a client |

## Run tests

```powershell
dotnet test PoolGate.sln -c Release
```

This starts the same local PostgreSQL and stops it at the end. To use another server, set `POOLGATE_TEST_POSTGRES` to its connection string first. CI does that with a `postgres:16` container.

The mutation check takes 15 to 25 minutes on the laptop below:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\mutation-check.ps1
```

## Run with Docker

```powershell
docker compose up --build
```

This starts PostgreSQL 16 and PoolGate, with the page at http://localhost:8210 and the proxy on port 6410.

## Limits

- **No encryption.** PoolGate declines TLS. Passwords are not sent, but data is readable on the wire. Keep it on one machine or a private network.
- **All clients of a pool use one PostgreSQL role.** PostgreSQL cannot tell them apart.
- **Slower for tiny queries**, because of the reset after each transaction.
- **A client that keeps a transaction open keeps a connection.** Set `idle_in_transaction_session_timeout` in PostgreSQL.
- **`DISCARD ALL` has gaps:** the seed of `random()`, loaded libraries, and state inside extensions and some procedural languages stay.
- **The admin API has no login** and listens only on this machine.
- One process, no replication protocol, no `options` in the startup packet.

More in [docs/DESIGN.md](docs/DESIGN.md#limits).

## Prior art

- [PgBouncer](https://github.com/pgbouncer/pgbouncer) is the pooler that everybody uses, and the source of the idea and of the terms session and transaction pooling. I read its feature list, its configuration reference, its changelog and some of its issues, but not its code. The changelog was my checklist: releasing a connection while a message is still being forwarded (CVE-2026-145683), a cancel request that hits another client ([#717](https://github.com/pgbouncer/pgbouncer/pull/717)), pipelines released too early ([#52](https://github.com/pgbouncer/pgbouncer/issues/52)), COPY data after the end of the COPY ([#1471](https://github.com/pgbouncer/pgbouncer/pull/1471)), empty passwords (CVE-2026-145680), `DISCARD ALL` in one batch with Parse ([#1706](https://github.com/pgbouncer/pgbouncer/issues/1706)), statements that run on after a crash ([#63](https://github.com/pgbouncer/pgbouncer/issues/63)). Two choices differ. PoolGate resets the connection after every transaction, where PgBouncer leaves session state alone in transaction mode by default. And PgBouncer shares prepared statements between clients by their text and keeps them on the server, which is faster; PoolGate does not share them.
- [PostgreSQL 16: Frontend/Backend Protocol](https://www.postgresql.org/docs/16/protocol.html), above all the chapters on message flow and SASL authentication, and [DISCARD](https://www.postgresql.org/docs/16/sql-discard.html).
- [RFC 5802](https://www.rfc-editor.org/rfc/rfc5802) and [RFC 7677](https://www.rfc-editor.org/rfc/rfc7677) define SCRAM-SHA-256. I read only parts of them. A test uses the example from RFC 7677.

No code was copied from any of these.

## Project structure

```
src/PoolGate.Core            Ledger, prepared statements, messages, SCRAM
src/PoolGate.Proxy           Listener, client sessions, server connections, pool
src/PoolGate.LocalPostgres   PostgreSQL as a child process
src/PoolGate.Demo            Host, admin API, page, demo clients, benchmark
tests/PoolGate.Tests         Unit tests and tests against PostgreSQL
scripts/                     Mutation check; smoke test for the Docker stack
docs/                        Design notes and decision records
```

## What I'd add next

- TLS towards clients and PostgreSQL.
- Prepared statements that stay on the server connections, to save planning time.
- Pools per role, with one limit over all of them.
