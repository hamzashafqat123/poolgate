# 1. When a server connection may change hands

**Context.** In transaction mode a server connection serves one client after another. If it changes hands too early, one client gets the reply, the transaction or the settings of another. PostgreSQL ends a request with `ReadyForQuery` and a transaction status, but that message alone is not enough: the client may already have sent more requests, or may be in the middle of sending one.

**Decision.** Three conditions, checked in one place (`TryRelease`) under one lock:

1. **Nothing is owed.** `ReplyLedger` records every message before its first byte is sent, and removes it when PostgreSQL answers. PostgreSQL answers strictly in order, so each reply must fit the oldest open entry. A reply that does not fit ends both connections.
2. **No transaction is open.** The last status is `I`.
3. **The client is not sending.** A message that has started must be complete. A row of a failed `COPY` can still be on its way when the transaction is already over.

If the third condition is the only one missing, the release is delayed until the end of that message. The loop that sends the message then does it itself, before it looks at the next one. Whether to release now or later is decided under the lock before the client gets the last reply. A client that has its reply can therefore never be faster than the release.

After that the connection runs `DISCARD ALL`, always, and only then goes to the next client. The reply to `DISCARD ALL` must be exactly that reply, which is a second check of the count.

**Alternatives.**
- *Count only Sync and Query messages.* Simpler, and enough to release at the right time. But errors, COPY and hidden Parse messages (ADR 2) all change what the next reply means, so the exact account is needed anyway.
- *Skip the reset in transaction mode*, as PgBouncer does by default. It saves one round trip per transaction, and a client's `SET` then stays for a stranger. That would break the guarantee of this project.
- *Reset only after commands that look like they change the session.* Any `SELECT` can call `set_config`, so there is no safe list.

**Consequences.**
- The first version left a delayed release to the loop that reads replies. Sometimes the next request of the same client was faster, and then it kept its connection and its `SET`. No other client could see it, but the reset was skipped. The test with 300 clients found this once in about 15 runs. The first fix still left a small gap, which only a run with artificial pauses showed.
- Each transaction costs an extra `DISCARD ALL` on the server. The client does not wait for it, but the connection is busy for that time. The benchmark shows the price.
- Session state never survives a transaction, not even by luck. A program that relies on it fails in the first test and not once a week.
- A `Sync` inside a `COPY FROM STDIN` cannot be counted: PostgreSQL ignores it, unless the COPY had already failed. In transaction mode the client gets a clear error. In session mode the connection is closed after use.
- A client that sends the next request before it has the last reply (pipelining) keeps its connection, and with it its settings.
