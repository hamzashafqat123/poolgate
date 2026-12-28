using PoolGate.Core;

namespace PoolGate.Proxy;

public enum PoolMode
{
    /// <summary>A client keeps its server connection for one transaction.</summary>
    Transaction,

    /// <summary>A client keeps its server connection until it disconnects.</summary>
    Session,
}

public sealed class ProxyOptions
{
    public string ListenAddress { get; set; } = "127.0.0.1";

    /// <summary>0 picks a free port.</summary>
    public int Port { get; set; } = 6410;

    public int MaxClients { get; set; } = 1000;

    /// <summary>Connections that have not logged in yet. When all places are taken, new ones wait to be accepted.</summary>
    public int MaxPendingLogins { get; set; } = 100;

    public TimeSpan LoginTimeout { get; set; } = TimeSpan.FromSeconds(15);

    public int MaxMessageBytes { get; set; } = 256 * 1024 * 1024;

    /// <summary>The largest Parse message that is kept, so that its statement can be prepared again.</summary>
    public int MaxStatementBytes { get; set; } = 256 * 1024;

    public int MaxStatementBytesPerClient { get; set; } = 4 * 1024 * 1024;

    /// <summary>How long clients may finish their transactions after a request to stop.</summary>
    public TimeSpan DrainTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>User name to password or SCRAM-SHA-256 verifier.</summary>
    public Dictionary<string, string> Users { get; set; } = [];

    public List<PoolOptions> Pools { get; set; } = [];

    public void Validate()
    {
        Require(Pools.Count > 0, "At least one pool is needed.");
        Require(Pools.Select(p => p.Name).Distinct().Count() == Pools.Count, "Two pools have the same name.");
        Require(MaxClients > 0 && MaxPendingLogins > 0, "MaxClients and MaxPendingLogins must be positive.");
        Require(MaxMessageBytes >= 1024 && MaxStatementBytes >= 1024, "The message limits must be 1024 or more.");
        Require(LoginTimeout > TimeSpan.Zero && DrainTimeout >= TimeSpan.Zero, "The time limits must be positive.");
        foreach (var pool in Pools)
        {
            Require(pool.Name.Length > 0 && pool.Host.Length > 0 && pool.User.Length > 0, "A pool needs Name, Host and User.");
            Require(pool.Size > 0, $"Pool {pool.Name}: Size must be positive.");
            Require(pool is { WaitTimeout.Ticks: > 0, ConnectTimeout.Ticks: > 0, CleanupTimeout.Ticks: > 0 },
                $"Pool {pool.Name}: the time limits must be positive.");
            Require(pool.Users.All(Users.ContainsKey), $"Pool {pool.Name}: Users names somebody who is not in the user list.");
        }

        foreach (var (user, secret) in Users)
        {
            try
            {
                ScramVerifier.FromSecret(secret);
            }
            catch (ArgumentException e)
            {
                throw new InvalidOperationException($"User {user}: {e.Message}");
            }
        }
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }
}

/// <summary>One database, reached through at most <see cref="Size"/> connections that all use one PostgreSQL role.</summary>
public sealed class PoolOptions
{
    /// <summary>The database name that clients ask for.</summary>
    public string Name { get; set; } = "";

    public string Host { get; set; } = "127.0.0.1";

    public int Port { get; set; } = 5432;

    /// <summary>The real database. Empty means the same as <see cref="Name"/>.</summary>
    public string Database { get; set; } = "";

    public string User { get; set; } = "";

    public string Password { get; set; } = "";

    public PoolMode Mode { get; set; } = PoolMode.Transaction;

    public int Size { get; set; } = 10;

    /// <summary>Who may use this pool. Empty means every user in the list.</summary>
    public List<string> Users { get; set; } = [];

    /// <summary>How long a request may wait for a server connection.</summary>
    public TimeSpan WaitTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public TimeSpan ServerLifetime { get; set; } = TimeSpan.FromHours(1);

    public TimeSpan ServerIdleTimeout { get; set; } = TimeSpan.FromMinutes(10);

    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>How long cleaning a used connection may take before it is closed instead.</summary>
    public TimeSpan CleanupTimeout { get; set; } = TimeSpan.FromSeconds(10);
}
