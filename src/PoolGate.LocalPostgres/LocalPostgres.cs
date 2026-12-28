using System.Net;
using System.Net.Sockets;
using MysticMind.PostgresEmbed;
using Npgsql;

namespace PoolGate.LocalPostgres;

/// <summary>
/// A real PostgreSQL 16 server, started as a child process with a temporary database, for the demo, the benchmark and
/// local tests. The first start downloads it (checksum verified) into .postgres in this repository; nothing is installed.
/// </summary>
public sealed class LocalServer : IAsyncDisposable
{
    private readonly PgServer _server;

    private LocalServer(PgServer server) => _server = server;

    public int Port => _server.PgPort;

    /// <summary>The superuser, who needs no password from this machine. Every other role has to use scram-sha-256.</summary>
    public string AdminConnectionString =>
        $"Host=127.0.0.1;Port={Port};Username={_server.PgUser};Database=postgres;Pooling=false";

    public static async Task<LocalServer> StartAsync(int maxConnections = 60, CancellationToken cancel = default)
    {
        var folder = Path.Combine(FindRepository(), ".postgres");
        Directory.CreateDirectory(folder);
        var server = new PgServer(new PgServerOptions
        {
            PgVersion = "16",
            Port = FreePort(),
            DbDir = folder,
            BinariesDir = Path.Combine(folder, "binaries"),
            RequireChecksum = true,
            StartupTimeout = TimeSpan.FromSeconds(90),
            ShutdownTimeout = TimeSpan.FromSeconds(30),
            Locale = "C", // The one locale every machine has.
            // Small on purpose: this runs next to an IDE on a laptop.
            ServerParams = new Dictionary<string, string>
            {
                ["shared_buffers"] = "16MB",
                ["max_connections"] = $"{maxConnections}",
                ["work_mem"] = "1MB",
                ["maintenance_work_mem"] = "16MB",
                ["max_wal_size"] = "128MB",
                ["min_wal_size"] = "32MB",
                ["max_worker_processes"] = "2",
                ["max_parallel_workers"] = "0",
                ["max_wal_senders"] = "0",
                ["wal_level"] = "minimal",
                ["autovacuum_max_workers"] = "1",
                ["jit"] = "off",
            },
        });
        try
        {
            await server.StartAsync(cancel);
            await RequirePasswordsAsync(server, cancel);
        }
        catch
        {
            await server.DisposeAsync();
            throw;
        }

        return new LocalServer(server);
    }

    /// <summary>Kills the server and all its processes without warning, as a crash would.</summary>
    public Task KillAsync() => _server.KillAsync();

    /// <summary>Starts it again on the same port with the same data.</summary>
    public Task StartAgainAsync() => _server.StartAsync();

    /// <summary>Stops the server and deletes its data.</summary>
    public ValueTask DisposeAsync() => _server.DisposeAsync();

    private static async Task RequirePasswordsAsync(PgServer server, CancellationToken cancel)
    {
        await using var admin = new NpgsqlConnection($"Host=127.0.0.1;Port={server.PgPort};Username={server.PgUser};Database=postgres;Pooling=false");
        await admin.OpenAsync(cancel);
        await using var where = new NpgsqlCommand("SHOW hba_file", admin);
        var file = (string)(await where.ExecuteScalarAsync(cancel))!;
        await File.WriteAllTextAsync(file,
            $"""
            host all {server.PgUser} 127.0.0.1/32 trust
            host all {server.PgUser} ::1/128 trust
            host all all 127.0.0.1/32 scram-sha-256
            host all all ::1/128 scram-sha-256

            """, cancel);
        await using var reload = new NpgsqlCommand("SELECT pg_reload_conf()", admin);
        await reload.ExecuteNonQueryAsync(cancel);

        // The new rules hold as soon as the file has been read again.
        await using var active = new NpgsqlCommand(
            "SELECT count(*) = 0 FROM pg_hba_file_rules WHERE auth_method = 'trust' AND NOT (user_name @> ARRAY[@me])", admin);
        active.Parameters.AddWithValue("me", server.PgUser);
        while (!(bool)(await active.ExecuteScalarAsync(cancel))!)
        {
            await Task.Delay(50, cancel);
        }
    }

    private static int FreePort()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        return ((IPEndPoint)probe.LocalEndpoint).Port;
    }

    private static string FindRepository()
    {
        for (var folder = new DirectoryInfo(AppContext.BaseDirectory); folder is not null; folder = folder.Parent)
        {
            if (File.Exists(Path.Combine(folder.FullName, "PoolGate.sln")))
            {
                return folder.FullName;
            }
        }

        return Path.Combine(Path.GetTempPath(), "poolgate");
    }
}
