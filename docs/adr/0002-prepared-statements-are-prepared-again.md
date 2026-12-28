# 2. Prepared statements are prepared again on each connection

**Context.** Drivers prepare a statement once and use its name many times. In PostgreSQL the name belongs to one connection. In transaction mode the next use can arrive at another connection, and `DISCARD ALL` has removed all statements from this one too. Even clients that never "prepare" anything are affected: some send Parse and Bind in two separate round trips.

**Decision.** PoolGate keeps the Parse messages of each client. When a client uses a name that its current connection does not have, PoolGate sends the Parse message first and hides the `ParseComplete`. This costs no extra round trip.

- Names are not changed, because a clean connection has no names to collide with.
- **Statements are never shared between clients, not even with the same text.** The text does not fix the meaning: `'02/03/2026'::date` is evaluated when the statement is prepared, under the `DateStyle` of that client.
- A change counts only when the server confirms it. If a batch fails, its later Parse and Close messages never happened.
- `DEALLOCATE` and `DISCARD ALL` as SQL text are recognised by their command tag.
- The memory is limited: 256 KB per statement and 4 MB per client by default.

**Alternatives.**
- *Reject named statements in transaction mode.* Honest and small, but Npgsql, JDBC and others then need special settings.
- *Keep statements on the server connections and share them by text*, as PgBouncer does since version 1.21. This saves parsing and planning. It needs renaming, a cache per connection, and a reset that spares the statements. It also has the problem with settings above.

**Consequences.**
- Preparing brings no speed in transaction mode, because PostgreSQL parses and plans again in each transaction. The benchmark has a row for this.
- `PREPARE` as SQL text ends with the transaction. PoolGate does not parse SQL.
- A statement prepared after `SET LOCAL` is prepared again without that setting.
