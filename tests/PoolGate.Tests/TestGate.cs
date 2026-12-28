using System.Diagnostics;
using Npgsql;
using PoolGate.Proxy;

namespace PoolGate.Tests;

/// <summary>A PoolGate of its own for one test, in front of a database of its own.</summary>
public sealed class TestGate : IAsyncDisposable
{
    public const string User = "tester";
    public const string Password = "test-password";

    /// <summary>How long a test waits before it gives up. Much more than needed, because a CI machine can stall.</summary>
    public static readonly int Patience =
        int.TryParse(Environment.GetEnvironmentVariable("POOLGATE_TEST_PATIENCE"), out var seconds) ? seconds : 120;

    private readonly string _admin;
    private readonly ListLogger _log;
    private NpgsqlConnection? _observer;

    private TestGate(string admin, string database, ProxyServer proxy, FaultyLink link, ListLogger log)
    {
        _admin = admin;
        _log = log;
        Database = database;
        Proxy = proxy;
        Link = link;
    }

    public string Database { get; }

    public ProxyServer Proxy { get; }

    /// <summary>The network between PoolGate and PostgreSQL.</summary>
    public FaultyLink Link { get; }

    public int Port => Proxy.Port;

    /// <summary>Straight to PostgreSQL, with the same role that PoolGate uses.</summary>
    public string Direct { get; private set; } = "";

    /// <summary>The way an application would connect. Its own pool is off, so that every open is a new client.</summary>
    public string Pooled =>
        $"Host=127.0.0.1;Port={Port};Username={User};Password={Password};Database=app;Pooling=false;Timeout=60;Command Timeout=120";

    /// <summary>Everything PoolGate has logged so far.</summary>
    public string Log => string.Join('\n', _log.Lines);

    public PoolSnapshot Pool => Proxy.Snapshot().Pools[0];

    public static async Task<TestGate> StartAsync(
        PostgresFixture postgres, int size, PoolMode mode = PoolMode.Transaction, Action<ProxyOptions>? change = null) =>
        await StartAsync(postgres.AdminConnectionString, size, mode, change);

    public static async Task<TestGate> StartAsync(
        string admin, int size, PoolMode mode = PoolMode.Transaction, Action<ProxyOptions>? change = null)
    {
        var database = $"gate_{Guid.NewGuid():N}";
        await PostgresFixture.RunAsync(admin, $"CREATE DATABASE {database} OWNER {PostgresFixture.Role}");
        var target = new NpgsqlConnectionStringBuilder(admin);
        var link = new FaultyLink(target.Host!, target.Port);
        var options = new ProxyOptions
        {
            Port = 0,
            Users = { [User] = Password },
            Pools =
            {
                new PoolOptions
                {
                    Name = "app",
                    Host = "127.0.0.1",
                    Port = link.Port,
                    Database = database,
                    User = PostgresFixture.Role,
                    Password = PostgresFixture.RolePassword,
                    Mode = mode,
                    Size = size,
                    // Long, because nothing here may depend on the speed of the machine.
                    WaitTimeout = TimeSpan.FromSeconds(100),
                    CleanupTimeout = TimeSpan.FromSeconds(60),
                    ConnectTimeout = TimeSpan.FromSeconds(60),
                },
            },
            LoginTimeout = TimeSpan.FromSeconds(60),
        };
        change?.Invoke(options);
        var log = new ListLogger();
        var proxy = new ProxyServer(options, log);
        proxy.Start();
        return new TestGate(admin, database, proxy, link, log)
        {
            Direct = new NpgsqlConnectionStringBuilder(admin)
            {
                Username = PostgresFixture.Role,
                Password = PostgresFixture.RolePassword,
                Database = database,
            }.ConnectionString,
        };
    }

    public Task<RawClient> RawAsync(params (string Name, string Value)[] settings) =>
        RawClient.ConnectAsync("127.0.0.1", Port, User, Password, "app", settings);

    public Task<RawClient> RawDirectAsync(params (string Name, string Value)[] settings)
    {
        var direct = new NpgsqlConnectionStringBuilder(Direct);
        return RawClient.ConnectAsync(direct.Host!, direct.Port, direct.Username!, direct.Password!, Database, settings);
    }

    public async Task<NpgsqlConnection> OpenAsync(string more = "")
    {
        var connection = new NpgsqlConnection(Pooled + ";" + more);
        await connection.OpenAsync();
        return connection;
    }

    /// <summary>Runs SQL as the superuser in the test database, around PoolGate.</summary>
    public async Task<T> AskPostgresAsync<T>(string sql)
    {
        if (_observer is null)
        {
            _observer = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(_admin) { Database = Database }.ConnectionString);
            await _observer.OpenAsync();
        }

        await using var command = new NpgsqlCommand(sql, _observer);
        return (T)(await command.ExecuteScalarAsync())!;
    }

    public Task RunOnPostgresAsync(string sql) =>
        PostgresFixture.RunAsync(new NpgsqlConnectionStringBuilder(_admin) { Database = Database }.ConnectionString, sql);

    /// <summary>PostgreSQL's own count of the connections that PoolGate has open.</summary>
    public Task<long> CountServersAsync() => AskPostgresAsync<long>(
        $"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND usename = '{PostgresFixture.Role}'");

    public Task WaitForAsync(Func<PoolSnapshot, bool> condition, string what) =>
        WaitUntil(() => Task.FromResult(condition(Pool)), () => $"{what}; the pool is {Describe(Pool)}");

    public static async Task WaitUntil(Func<Task<bool>> condition, Func<string> what)
    {
        var clock = Stopwatch.StartNew();
        while (!await condition())
        {
            Assert.True(clock.Elapsed.TotalSeconds < Patience, $"Waited {Patience} s for: {what()}");
            await Task.Delay(5);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await Proxy.DisposeAsync();
        Link.Dispose();
        if (_observer is not null)
        {
            await _observer.DisposeAsync();
        }

        await PostgresFixture.RunAsync(_admin, $"DROP DATABASE IF EXISTS {Database} WITH (FORCE)");
    }

    private static string Describe(PoolSnapshot pool) =>
        $"{pool.Connections}/{pool.Size} connections, {pool.Waiting} waiting, " +
        string.Join(", ", pool.Servers.Select(s => $"{s.Id}: {s.State} {s.Client}"));
}
