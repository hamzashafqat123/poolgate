# 4. A connection keeps its place until PostgreSQL has let go

**Context.** Clients crash. PostgreSQL does not notice that a client is gone while a statement runs, because it reads from the socket only between statements. If the pool just closed the socket and opened a new connection, the old backend would still be working, and the server would have more connections than allowed, exactly when it is overloaded.

A cancel request has the opposite problem. It travels on its own connection and names a backend, not a statement. If it arrives late, it stops whatever the backend does by then.

**Decision.**

- **A client that vanishes:** PoolGate cancels its statement, ends an open COPY or batch, reads the rest of the replies and throws them away, rolls back and resets. The connection is then as good as new.
- **If that is not possible** (half a message was sent, or it takes longer than 10 seconds), PoolGate closes the connection. Its place in the pool stays taken until PostgreSQL has closed its side. Until then PoolGate repeats the cancel request every second.
- **Cancel requests** get a random secret per client, so a client can only name itself. The request is sent while holding the lock that also guards the release, and the next client gets the connection only after PostgreSQL has closed the cancel connection. PostgreSQL does that after sending the signal. If the signal is still handled a moment later, it hits the `DISCARD ALL`, which is repeated.
- **A client that says goodbye** (Terminate) right after a query is different: its query is carried out, as PostgreSQL would do.

**Alternatives.**
- *Always close a connection whose client left in the middle.* Fewer cases, but a crash of many clients then causes a storm of new connections, which are expensive in PostgreSQL.
- *Free the place at once.* Faster recovery, and the limit is no longer a limit.

**Consequences.**
- A statement that ignores its cancel request blocks one place. That is honest, because it also occupies a backend.
- If PostgreSQL's machine disappears without closing connections, TCP keepalive finds out after a minute or two.
- An `INSERT` whose client crashed may be cancelled, although PostgreSQL alone would have finished it. The client cannot know the outcome in either case.
