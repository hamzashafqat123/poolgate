using System.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PoolGate.LocalPostgres;
using PoolGate.Proxy;

namespace PoolGate.Demo;

/// <summary>
/// The same work directly on PostgreSQL and through PoolGate. Every case runs three times each way, in turns, and the
/// middle result counts. Clients, proxy and PostgreSQL share one machine.
/// </summary>
internal static class Benchmark
{
    private const int PoolSize = 8;
    private const int Rounds = 3;

    private static readonly TimeSpan _duration = TimeSpan.FromSeconds(4);

    public static async Task RunAsync()
    {
        await using var server = await LocalServer.StartAsync();
        var pool = new PoolOptions { Name = "bench", User = "poolgate_bench", Password = "local-demo-only", Port = server.Port, Size = PoolSize };
        await DemoDatabase.CreateAsync(server.AdminConnectionString, pool);
        var options = new ProxyOptions { Port = 0, Users = { ["demo"] = "local-demo-only" }, Pools = { pool } };
        await using var proxy = new ProxyServer(options, NullLogger<ProxyServer>.Instance);
        proxy.Start();

        const string Common = "Database=bench;Pooling=false;Timeout=60";
        var direct = $"Host=127.0.0.1;Port={server.Port};Username=poolgate_bench;Password=local-demo-only;{Common}";
        var pooled = $"Host=127.0.0.1;Port={proxy.Port};Username=demo;Password=local-demo-only;{Common}";

        Console.WriteLine($"Pool size {PoolSize}, {_duration.TotalSeconds:0} s per run, middle of {Rounds} runs\n");
        Console.WriteLine("| Case | Direct | p50 | p99 | Through PoolGate | p50 | p99 |");
        Console.WriteLine("|---|---|---|---|---|---|---|");
        await CompareAsync("1 client, `SELECT 1`", 1, connection => AskAsync(connection, "SELECT 1"));
        await CompareAsync("8 clients, `SELECT 1`", 8, connection => AskAsync(connection, "SELECT 1"));
        await CompareAsync("8 clients, prepared join", 8, connection => AskAsync(connection, Join), prepare: true);
        await CompareAsync("8 clients, transaction with 5 statements", 8, FiveStatementsAsync);
        await CompareAsync("8 clients, own `application_name`", 8, connection => AskAsync(connection, "SELECT 1"), more: ";Application Name=bench");
        await CompareAsync("8 clients, new connection for each `SELECT 1`", 8, null);
        await CompareAsync("1 client, 32 MB result", 1, ReadMuchAsync);
        await CompareAsync("300 clients, `SELECT 1`", 300, connection => AskAsync(connection, "SELECT 1"));

        async Task CompareAsync(string name, int clients, Func<NpgsqlConnection, Task>? work, bool prepare = false, string more = "")
        {
            more += prepare ? ";Max Auto Prepare=5;Auto Prepare Min Usages=1" : "";
            List<Result?> directly = [], through = [];
            for (var round = 0; round < Rounds; round++)
            {
                directly.Add(await MeasureAsync(direct + more, clients, work));
                through.Add(await MeasureAsync(pooled + more, clients, work));
            }

            Console.WriteLine($"| {name} | {Middle(directly)} | {Middle(through)} |");
        }
    }

    private const string Join =
        "SELECT count(*) FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid JOIN pg_type t ON t.oid = a.atttypid WHERE c.relname = 'pg_class'";

    private static async Task<Result?> MeasureAsync(string connectionString, int clients, Func<NpgsqlConnection, Task>? work)
    {
        var connections = new List<NpgsqlConnection>();
        try
        {
            for (var i = 0; work is not null && i < clients; i++)
            {
                var connection = new NpgsqlConnection(connectionString);
                connections.Add(connection);
                await connection.OpenAsync();
                await work(connection); // Warm-up.
            }

            var clock = Stopwatch.StartNew();
            var times = await Task.WhenAll(Enumerable.Range(0, clients).Select(i => Task.Run(async () =>
            {
                var mine = new List<double>();
                while (clock.Elapsed < _duration)
                {
                    var start = Stopwatch.GetTimestamp();
                    if (work is not null)
                    {
                        await work(connections[i]);
                    }
                    else
                    {
                        await using var once = new NpgsqlConnection(connectionString);
                        await once.OpenAsync();
                        await AskAsync(once, "SELECT 1");
                    }

                    mine.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
                }

                return mine;
            })));
            var seconds = clock.Elapsed.TotalSeconds;
            var all = times.SelectMany(t => t).Order().ToArray();
            return new Result(all.Length / seconds, all[all.Length / 2], all[(int)(all.Length * 0.99)]);
        }
        catch (PostgresException e) when (e.SqlState == "53300")
        {
            return null; // Too many connections.
        }
        finally
        {
            foreach (var connection in connections)
            {
                await connection.DisposeAsync();
            }
        }
    }

    private static string Middle(List<Result?> results) =>
        results.Contains(null) ? "refused: too many connections | - | -"
            : results.OrderBy(r => r!.PerSecond).ElementAt(results.Count / 2)!.ToString();

    private static async Task AskAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteScalarAsync();
    }

    private static async Task FiveStatementsAsync(NpgsqlConnection connection)
    {
        await using var transaction = await connection.BeginTransactionAsync();
        for (var i = 0; i < 5; i++)
        {
            await AskAsync(connection, "SELECT 1");
        }

        await transaction.CommitAsync();
    }

    private static async Task ReadMuchAsync(NpgsqlConnection connection)
    {
        await using var command = new NpgsqlCommand("SELECT repeat('x', 1024) FROM generate_series(1, 32768)", connection);
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
        }
    }

    private sealed record Result(double PerSecond, double Median, double Slowest)
    {
        public override string ToString() => FormattableString.Invariant($"{PerSecond:#,0.#}/s | {Median:0.00} ms | {Slowest:0.00} ms");
    }
}
