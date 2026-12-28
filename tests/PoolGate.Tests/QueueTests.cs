using PoolGate.Proxy;
using static PoolGate.Tests.RawClient;

namespace PoolGate.Tests;

[Collection(PostgresFixture.Collection)]
public sealed class QueueTests(PostgresFixture postgres)
{
    [Fact]
    public async Task First_come_first_served()
    {
        const int Clients = 40;
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE served (place serial, client int)");
        using var holder = await gate.RawAsync();
        var clients = await Task.WhenAll(Enumerable.Range(0, Clients).Select(_ => gate.RawAsync()));
        await holder.RunAsync("BEGIN");
        for (var i = 0; i < Clients; i++)
        {
            await clients[i].SendAsync(Query($"INSERT INTO served (client) VALUES ({i})"));
            await gate.WaitForAsync(p => p.Waiting == i + 1, $"client {i} waits");
        }

        await holder.RunAsync("COMMIT");
        await Task.WhenAll(clients.Select(c => c.ReadToReadyAsync()));
        Assert.Equal(string.Join(',', Enumerable.Range(0, Clients)),
            await gate.AskPostgresAsync<string>("SELECT string_agg(client::text, ',' ORDER BY place) FROM served"));
        Array.ForEach(clients, c => c.Dispose());
    }

    [Fact]
    public async Task Waiting_too_long_is_an_ordinary_sql_error()
    {
        ProxyOptions? options = null;
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o => options = o);
        using var holder = await gate.RawAsync();
        using var client = await gate.RawAsync();
        await holder.RunAsync("BEGIN");
        options!.Pools[0].WaitTimeout = TimeSpan.FromSeconds(0.3);

        Assert.Equal(["E", "Z"], (await client.RunAsync("SELECT 1")).Select(r => $"{r.Type}"));
        await client.SendAsync([.. Extended("SELECT 2"), .. Query("SELECT 3")]);
        var replies = await client.ReadToReadyAsync();
        Assert.Equal(["53300", ""], replies.Select(r => r.SqlState));
        Assert.Contains("no server connection became free", replies[0].Message, StringComparison.Ordinal);
        await client.ReadToReadyAsync();

        options.Pools[0].WaitTimeout = TimeSpan.FromSeconds(100);
        await holder.RunAsync("COMMIT");
        Assert.Equal("4", await client.AskAsync("SELECT 4"));
    }

    [Fact]
    public async Task A_connection_is_replaced_at_the_end_of_its_lifetime()
    {
        await using var gate = await TestGate.StartAsync(postgres, 2, change: o => o.Pools[0].ServerLifetime = TimeSpan.Zero);
        using var client = await gate.RawAsync();
        var processes = new HashSet<string>();
        for (var i = 0; i < 5; i++)
        {
            processes.Add(await client.AskAsync("SELECT pg_backend_pid()"));
            Assert.True(await gate.CountServersAsync() <= 2);
        }

        Assert.Equal(5, processes.Count);
    }

    [Fact]
    public async Task Idle_connections_are_closed()
    {
        await using var gate = await TestGate.StartAsync(postgres, 3, change: o => o.Pools[0].ServerIdleTimeout = TimeSpan.Zero);
        using var client = await gate.RawAsync();
        await client.AskAsync("SELECT 1");
        await gate.WaitForAsync(p => p.Connections == 0, "no connection is left");
        Assert.Equal(0, await gate.CountServersAsync());
        Assert.Equal("2", await client.AskAsync("SELECT 2"));
    }

    [Fact]
    public async Task Stopping_lets_transactions_finish_and_sends_idle_clients_away()
    {
        await using var gate = await TestGate.StartAsync(postgres, 2, change: o => o.DrainTimeout = TimeSpan.FromSeconds(100));
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)");
        using var busy = await gate.RawAsync();
        using var idle = await gate.RawAsync();
        await busy.RunAsync("BEGIN");
        await idle.AskAsync("SELECT 1");

        var stopping = gate.Proxy.StopAsync();
        Assert.Equal("57P01", (await idle.ReadAsync())!.SqlState);
        Assert.Null(await idle.ReadAsync());
        Assert.False(stopping.IsCompleted);
        await busy.RunAsync("INSERT INTO rows VALUES (1)");
        Assert.Equal("Z:I", (await busy.RunAsync("COMMIT"))[^1].ToString());
        Assert.Equal("57P01", (await busy.ReadAsync())!.SqlState);
        await stopping;

        Assert.Equal(1, await gate.AskPostgresAsync<long>("SELECT count(*) FROM rows"));
        Assert.Equal(0, await gate.CountServersAsync());
        await Assert.ThrowsAnyAsync<System.Net.Sockets.SocketException>(() => OpenAsync("127.0.0.1", gate.Port));
    }

    /// <summary>A real crash. This test has a PostgreSQL of its own.</summary>
    [Fact]
    public async Task PostgreSQL_is_killed_and_started_again_behind_the_proxy()
    {
        await using var server = await LocalPostgres.LocalServer.StartAsync();
        await PostgresFixture.CreateRoleAsync(server.AdminConnectionString);
        await using var gate = await TestGate.StartAsync(server.AdminConnectionString, 2);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)");
        using var running = await gate.RawAsync();
        using var open = await gate.RawAsync();
        using var idle = await gate.RawAsync();
        using var waiting = await gate.RawAsync();
        await idle.RunAsync("INSERT INTO rows VALUES (1)");
        await open.RunAsync("BEGIN; INSERT INTO rows VALUES (2)");
        await running.SendAsync(Query("SELECT pg_sleep(600)"));
        await gate.WaitForAsync(p => p.Servers.Count(s => s.State == "in use") == 2, "both connections are in use");
        await waiting.SendAsync(Query("SELECT 'patience'"));
        await gate.WaitForAsync(p => p.Waiting == 1, "one client waits");

        await server.KillAsync();

        // Those who had a connection are told, and lose theirs too: nobody knows how far their request got.
        foreach (var client in new[] { running, open })
        {
            var replies = await client.ReadToReadyAsync();
            Assert.StartsWith("E:", replies[0].ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain(replies, r => r.Type == 'Z');
        }

        await gate.WaitForAsync(p => p.LastConnectError is not null, "PoolGate notices that PostgreSQL is down");
        await server.StartAgainAsync();
        Assert.Contains(await waiting.ReadToReadyAsync(), r => r.ToString() == "D:patience");
        Assert.Equal("1", await idle.AskAsync("SELECT count(*) FROM rows"));
        Assert.True(await gate.AskPostgresAsync<bool>("SELECT count(*) <= 2 FROM pg_stat_activity WHERE usename = 'poolgate_test'"));
    }

    [Fact]
    public async Task A_client_whose_server_connection_is_killed_gets_the_reason_and_others_go_on()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var one = await gate.RawAsync();
        using var two = await gate.RawAsync();
        await one.RunAsync("BEGIN");
        await gate.RunOnPostgresAsync($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND usename = '{PostgresFixture.Role}'");
        Assert.Equal("57P01", (await one.ReadAsync())!.SqlState);
        Assert.Null(await one.ReadAsync());
        Assert.Equal("1", await two.AskAsync("SELECT 1"));

        // The same for a connection that nobody is using.
        await gate.WaitForAsync(p => p.Servers.All(s => s.State == "idle"), "the connection is free");
        await gate.RunOnPostgresAsync($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND usename = '{PostgresFixture.Role}'");
        await TestGate.WaitUntil(async () => await gate.CountServersAsync() == 0, () => "the backend is gone");
        Assert.Equal("2", await two.AskAsync("SELECT 2"));
    }
}
