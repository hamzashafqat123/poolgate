using Npgsql;
using static PoolGate.Tests.RawClient;

namespace PoolGate.Tests;

/// <summary>A cancel request stops the statement of its own client, or nothing at all.</summary>
[Collection(PostgresFixture.Collection)]
public sealed class CancelTests(PostgresFixture postgres)
{
    [Fact]
    public async Task A_driver_can_cancel_its_statement()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await using var connection = await gate.OpenAsync();
        await using var command = new NpgsqlCommand("SELECT pg_sleep(600)", connection);
        var running = command.ExecuteNonQueryAsync();
        await WaitForStatementAsync(gate, "pg_sleep");
        command.Cancel();
        var error = await Assert.ThrowsAsync<OperationCanceledException>(() => running);
        Assert.Equal("57014", Assert.IsType<PostgresException>(error.InnerException).SqlState);
        await using var after = new NpgsqlCommand("SELECT 5", connection);
        Assert.Equal(5, await after.ExecuteScalarAsync());
    }

    /// <summary>
    /// The dangerous case, made to happen every time: the statement ends while its cancel request is still on the way
    /// to PostgreSQL, and another client is waiting for the same connection.
    /// </summary>
    [Fact]
    public async Task A_late_cancel_request_does_not_hit_the_next_client()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await using var keeper = new NpgsqlConnection(gate.Direct);
        await keeper.OpenAsync();
        await RunAsync(keeper, "SELECT pg_advisory_lock(1), pg_advisory_lock(2)");
        using var one = await gate.RawAsync();
        using var two = await gate.RawAsync();

        await one.SendAsync(Query("SELECT 'one' FROM pg_advisory_xact_lock(1)"));
        await WaitForStatementAsync(gate, "'one'");
        gate.Link.HoldCancels();
        var cancelling = CancelAsync(gate.Port, one.ProcessId, one.Secret);
        await TestGate.WaitUntil(() => Task.FromResult(gate.Link.CancelsHeld == 1), () => "the cancel request is on its way");

        await two.SendAsync(Query("SELECT 'two' FROM pg_advisory_xact_lock(2)"));
        await gate.WaitForAsync(p => p.Waiting == 1, "the second client waits");
        await RunAsync(keeper, "SELECT pg_advisory_unlock(1)");
        Assert.Contains(await one.ReadToReadyAsync(), r => r.ToString() == "D:one");

        // If the second client got the connection too early, wait until it is an easy target.
        for (var i = 0; i < 20 && await CountStatementsAsync(gate, "'two'") == 0; i++)
        {
            await Task.Delay(50);
        }

        gate.Link.DeliverCancels();
        await cancelling;
        await WaitForStatementAsync(gate, "'two'");
        await RunAsync(keeper, "SELECT pg_advisory_unlock(2)");
        Assert.Contains(await two.ReadToReadyAsync(), r => r.ToString() == "D:two");
    }

    [Fact]
    public async Task Cancelling_all_the_time_never_disturbs_the_neighbours()
    {
        await using var gate = await TestGate.StartAsync(postgres, 2);
        using var stop = new CancellationTokenSource();
        var neighbours = Enumerable.Range(0, 4).Select(id => Task.Run(async () =>
        {
            using var client = await gate.RawAsync();
            for (var i = 0; !stop.IsCancellationRequested; i++)
            {
                Assert.Equal($"{id}.{i}", await client.AskAsync($"SELECT '{id}.{i}' FROM pg_sleep(0.001)"));
            }
        })).ToArray();

        var cancelled = 0;
        await Task.WhenAll(Enumerable.Range(0, 4).Select(async id =>
        {
            var random = new Random(id);
            using var client = await gate.RawAsync();
            for (var i = 0; i < 100; i++)
            {
                await client.SendAsync(Query("SELECT pg_sleep(0.005)"));
                await Task.Delay(random.Next(12));
                var cancel = CancelAsync(gate.Port, client.ProcessId, client.Secret);
                var replies = await client.ReadToReadyAsync();
                Assert.All(replies.Where(r => r.Type == 'E'), r => Assert.Equal("57014", r.SqlState));
                Interlocked.Add(ref cancelled, replies.Count(r => r.Type == 'E'));
                await cancel;
            }
        }));
        await stop.CancelAsync();
        await Task.WhenAll(neighbours);
        Assert.True(cancelled > 0);
    }

    [Fact]
    public async Task A_cancel_request_with_a_wrong_secret_does_nothing()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var client = await gate.RawAsync();
        await using var keeper = new NpgsqlConnection(gate.Direct);
        await keeper.OpenAsync();
        await RunAsync(keeper, "SELECT pg_advisory_lock(1)");
        await client.SendAsync(Query("SELECT 'still here' FROM pg_advisory_xact_lock(1)"));
        await WaitForStatementAsync(gate, "still here");
        await CancelAsync(gate.Port, client.ProcessId, client.Secret ^ 1);
        await CancelAsync(gate.Port, client.ProcessId + 1, client.Secret);
        await RunAsync(keeper, "SELECT pg_advisory_unlock(1)");
        Assert.Contains(await client.ReadToReadyAsync(), r => r.ToString() == "D:still here");
    }

    [Fact]
    public async Task A_waiting_client_can_leave_the_queue_with_a_cancel_request()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var holder = await gate.RawAsync();
        using var client = await gate.RawAsync();
        await holder.RunAsync("BEGIN");
        await client.SendAsync(Query("SELECT 1"));
        await gate.WaitForAsync(p => p.Waiting == 1, "the client waits");
        await CancelAsync(gate.Port, client.ProcessId, client.Secret);
        var replies = await client.ReadToReadyAsync();
        Assert.Equal(["57014", ""], replies.Select(r => r.SqlState));
        await holder.RunAsync("COMMIT");
        Assert.Equal("2", await client.AskAsync("SELECT 2"));
    }

    private static Task WaitForStatementAsync(TestGate gate, string text) =>
        TestGate.WaitUntil(async () => await CountStatementsAsync(gate, text) > 0, () => $"PostgreSQL runs {text}");

    private static Task<long> CountStatementsAsync(TestGate gate, string text) => gate.AskPostgresAsync<long>(
        $"SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND pid <> pg_backend_pid() AND datname = current_database() AND position($x${text}$x$ in query) > 0");

    private static async Task RunAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }
}
