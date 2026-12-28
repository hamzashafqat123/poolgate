# 3. The proxy checks passwords itself

**Context.** Clients must log in, and PoolGate must log in to PostgreSQL. With SCRAM, a proxy in the middle cannot pass a login through: the proof is only good for the one exchange it was made for. That is the point of SCRAM.

**Decision.** Two separate logins.

- **Client to PoolGate:** SCRAM-SHA-256 against a list of users in the configuration. An entry can be the verifier that PostgreSQL stores in `pg_authid.rolpassword`, which does not contain the password.
- **PoolGate to PostgreSQL:** each pool has one role and one password. SCRAM-SHA-256 or no password; MD5 and plain text are refused. PoolGate checks that the server knows the password too.

Small rules that come from other people's bugs: an empty password stops the start. An unknown user goes through the same steps as a wrong password, with a salt that does not change. The number of iterations a server may ask for has a limit. Login messages are limited to 4 KB (10 KB for the first packet), and only 100 connections at a time may be logging in; others wait in the backlog of the operating system. Passwords and messages from clients are never logged.

**Alternatives.**
- *Trust everybody and leave it to the network.* Too easy to get wrong.
- *Ask PostgreSQL for the verifier* (`auth_query` in PgBouncer). Practical with many users, but needs a role that can read password data, and more states during the login.
- *One pool per user*, so that PostgreSQL sees who it is. That is the right choice when permissions depend on the role. But 50 users with 10 connections each are 500 connections again.

**Consequences.**
- PostgreSQL sees only the role of the pool. `current_user` is the same for all clients of a pool, and they must trust each other with the data of that role.
- A plain password in the configuration must be ASCII, because PoolGate does not implement SASLprep. A verifier has no such limit.
- There is no TLS. PoolGate answers `N` to an encryption request. The password is still not sent, but the data is readable on the wire, so keep it on one machine or a private network.
