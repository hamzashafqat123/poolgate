using Npgsql;
using PoolGate.Proxy;

namespace PoolGate.Demo;

/// <param name="Transactions">Finished and checked.</param>
/// <param name="Wrong">Answers that belonged to somebody else, or were not what the client had written.</param>
/// <param name="Traces">How often a client found a setting or an unfinished row of somebody else.</param>
/// <param name="Errors">Transactions that failed with an error, for example while PostgreSQL was down.</param>
public sealed record TrafficState(int Clients, long Transactions, long Wrong, long Traces, long Errors, CrashResult? LastCrash);

/// <param name="RowsLeft">Rows of the crashed clients that are visible to others. They never committed.</param>
public sealed record CrashResult(int Clients, long RowsLeft, long MillisecondsToRecover);

/// <summary>
/// Demo clients. Each has a PostgreSQL connection of its own to PoolGate, works in short transactions with pauses, and
/// checks that everything it gets is its own.
/// </summary>
internal sealed class Traffic(ProxyServer proxy, ProxyOptions options)
{
    public const int MaxClients = 400;
    private const int Crashing = 8;

    private readonly object _lock = new();
    private readonly List<(CancellationTokenSource Stop, Task Task)> _clients = [];
    private readonly SemaphoreSlim _crash = new(1);
    private bool _stopped;
    private long _transactions;
    private long _wrong;
    private long _traces;
    private long _errors;
    private int _lastId;
    private CrashResult? _lastCrash;

    private string ConnectionString =>
        $"Host=127.0.0.1;Port={proxy.Port};Username={User};Password={options.Users[User]};Database={options.Pools[0].Name};Pooling=false;Timeout=60";

    private string User => options.Pools[0].Users.FirstOrDefault() ?? options.Users.Keys.First();

    public void SetClients(int count)
    {
        lock (_lock)
        {
            while (!_stopped && _clients.Count < count)
            {
                var stop = new CancellationTokenSource();
                var id = ++_lastId;
                _clients.Add((stop, Task.Run(() => WorkAsync(id, stop.Token))));
            }

            while (_clients.Count > count)
            {
                _clients[^1].Stop.Cancel();
                _clients.RemoveAt(_clients.Count - 1);
            }
        }
    }

    public async Task StopAsync()
    {
        Task[] tasks;
        lock (_lock)
        {
            _stopped = true;
            tasks = [.. _clients.Select(c => c.Task)];
        }

        SetClients(0);
        await Task.WhenAll(tasks);
    }

    public TrafficState Snapshot()
    {
        lock (_lock)
        {
            return new TrafficState(_clients.Count, Interlocked.Read(ref _transactions), Interlocked.Read(ref _wrong),
                Interlocked.Read(ref _traces), Interlocked.Read(ref _errors), _lastCrash);
        }
    }

    public async Task<CrashResult> CrashAsync(CancellationToken cancel)
    {
        await _crash.WaitAsync(cancel);
        try
        {
            var victims = await Task.WhenAll(Enumerable.Range(1, Crashing).Select(i => CrashingClient.StartAsync(
                proxy.Port, User, options.Users[User], options.Pools[0].Name,
                $"BEGIN; SET app.trace = 'crashed client'; INSERT INTO orders VALUES ({-i}, 0); SELECT pg_sleep(60)", cancel)));

            // Long enough to be seen on the page: the crashing clients now hold every server connection.
            await Task.Delay(1500, cancel);
            Array.ForEach(victims, v => v.Vanish());
            var clock = System.Diagnostics.Stopwatch.StartNew();
            await using var connection = new NpgsqlConnection(ConnectionString);
            await connection.OpenAsync(cancel);
            await using var command = new NpgsqlCommand("SELECT count(*) FROM orders WHERE client < 0", connection);
            return _lastCrash = new CrashResult(Crashing, (long)(await command.ExecuteScalarAsync(cancel))!, clock.ElapsedMilliseconds);
        }
        finally
        {
            _crash.Release();
        }
    }

    private async Task WorkAsync(int id, CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await using var connection = new NpgsqlConnection(ConnectionString);
                await connection.OpenAsync(stop);
                for (var number = 1L; ; number++)
                {
                    await Task.Delay(Random.Shared.Next(200, 1800), stop);
                    await OrderAsync(connection, id, number);
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (NpgsqlException)
            {
                Interlocked.Increment(ref _errors);
                await Task.WhenAny(Task.Delay(1000, stop));
            }
        }
    }

    /// <summary>One transaction: look for traces of others, write a row, work a little, read the row back.</summary>
    private async Task OrderAsync(NpgsqlConnection connection, int id, long number)
    {
        await using var transaction = await connection.BeginTransactionAsync();
        await using (var look = new NpgsqlCommand(
            "SELECT coalesce(current_setting('app.trace', true), '') <> '' OR EXISTS (SELECT FROM orders WHERE client < 0)", connection))
        {
            if ((bool)(await look.ExecuteScalarAsync())!)
            {
                Interlocked.Increment(ref _traces);
            }
        }

        await using (var set = new NpgsqlCommand("SELECT set_config('app.trace', $1, false)", connection)
        { Parameters = { new() { Value = $"client {id}" } } })
        {
            await set.ExecuteNonQueryAsync();
        }

        await using (var batch = new NpgsqlBatch(connection)
        {
            BatchCommands =
            {
                new("DELETE FROM orders WHERE client = $1") { Parameters = { new() { Value = id } } },
                new("INSERT INTO orders VALUES ($1, $2)") { Parameters = { new() { Value = id }, new() { Value = number } } },
                new($"SELECT pg_sleep({Random.Shared.Next(5, 40) / 1000.0})"),
            },
        })
        {
            await batch.ExecuteNonQueryAsync();
        }

        await using (var read = new NpgsqlCommand(
            "SELECT client || '/' || number || '/' || current_setting('app.trace') FROM orders WHERE client = $1", connection)
        { Parameters = { new() { Value = id } } })
        {
            if ((string?)await read.ExecuteScalarAsync() != $"{id}/{number}/client {id}")
            {
                Interlocked.Increment(ref _wrong);
            }
        }

        await transaction.CommitAsync();
        Interlocked.Increment(ref _transactions);
    }
}
