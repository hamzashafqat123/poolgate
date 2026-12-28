namespace PoolGate.Proxy;

public sealed record ProxySnapshot(
    IReadOnlyList<PoolSnapshot> Pools, IReadOnlyList<ClientSnapshot> Clients, int PendingLogins, bool Stopping);

/// <param name="Connections">Places taken, including connections that are being opened or closed.</param>
/// <param name="Handovers">How often a connection came back from a client.</param>
/// <param name="Closed">Connections closed so far, for whatever reason.</param>
public sealed record PoolSnapshot(
    string Name, PoolMode Mode, int Size, int Connections, int Opening, int Waiting, long Handovers, long Closed,
    string? LastConnectError, IReadOnlyList<ServerSnapshot> Servers);

public sealed record ServerSnapshot(int Id, int BackendPid, string State, int? Client);

/// <param name="State">idle, waiting, active, in transaction or in failed transaction.</param>
public sealed record ClientSnapshot(int Id, string User, string Pool, string ApplicationName, string State, int? Server);
