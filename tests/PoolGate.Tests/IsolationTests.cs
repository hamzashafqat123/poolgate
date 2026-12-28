using System.Collections.Concurrent;
using Npgsql;
using PoolGate.Proxy;
using static PoolGate.Tests.RawClient;

namespace PoolGate.Tests;

/// <summary>Many clients, few server connections, and nobody sees anything of anybody else.</summary>
[Collection(PostgresFixture.Collection)]
public sealed class IsolationTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Three_hundred_clients_share_four_connections_and_each_gets_its_own_answers()
    {
        const int Clients = 300;
        const int Size = 4;
        await using var gate = await TestGate.StartAsync(postgres, Size);
        await gate.RunOnPostgresAsync($"CREATE TABLE door (id int); GRANT ALL ON door TO {PostgresFixture.Role}");
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE notes (client int, text text)");

        // A locked table is the barrier: nobody gets an answer until everybody has asked.
        await using var keeper = new NpgsqlConnection(gate.Direct);
        await keeper.OpenAsync();
        await using var barrier = await keeper.BeginTransactionAsync();
        await RunAsync(keeper, "LOCK TABLE door IN ACCESS EXCLUSIVE MODE");

        using var stop = new CancellationTokenSource();
        var most = 0L;
        var watching = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                most = Math.Max(most, await gate.CountServersAsync() - 1); // The keeper uses the same role.
            }
        });

        try
        {
            var clients = Enumerable.Range(0, Clients).Select(id => Task.Run(() => UseAsync(gate, id))).ToArray();
            await gate.WaitForAsync(p => p.Waiting == Clients - Size, "all others wait");
            Assert.Equal(Clients, gate.Proxy.Snapshot().Clients.Count);
            await barrier.CommitAsync();
            await Task.WhenAll(clients);
        }
        finally
        {
            await stop.CancelAsync();
            await watching;
        }

        Assert.Equal(Size, most);
        Assert.Equal(Clients * 5L, await gate.AskPostgresAsync<long>("SELECT count(*) FROM notes"));

        static async Task UseAsync(TestGate gate, int id)
        {
            await using var connection = await gate.OpenAsync();
            Assert.Equal(id, await AskAsync<int>(connection, $"SELECT {id} FROM (SELECT count(*) FROM door) AS d"));
            for (var round = 0; round < 5; round++)
            {
                // One transaction on one connection: a setting, a temporary table and a row that must all be its own.
                await using var transaction = await connection.BeginTransactionAsync();
                var name = await AskAsync<string>(connection, "SELECT current_setting('application_name')");
                Assert.True(name == "poolgate", $"Client {id} found the setting '{name}'.");
                await RunAsync(connection, $"SET application_name = 'client {id}'");
                await RunAsync(connection, $"CREATE TEMP TABLE mine AS SELECT {id} AS id, g FROM generate_series(1, 20) g");
                await RunAsync(connection, $"INSERT INTO notes VALUES ({id}, 'round {round}')");
                Assert.Equal($"client {id}", await AskAsync<string>(connection, "SELECT current_setting('application_name')"));
                await using (var command = new NpgsqlCommand("SELECT id FROM mine", connection))
                await using (var reader = await command.ExecuteReaderAsync())
                {
                    var rows = 0;
                    while (await reader.ReadAsync())
                    {
                        Assert.Equal(id, reader.GetInt32(0));
                        rows++;
                    }

                    Assert.Equal(20, rows);
                }

                await transaction.CommitAsync();
                await using var question = new NpgsqlCommand("SELECT $1 || ' of ' || count(*) FROM notes WHERE client = $2", connection)
                {
                    Parameters = { new() { Value = $"{id}.{round}" }, new() { Value = id } },
                };
                Assert.Equal($"{id}.{round} of {round + 1}", await question.ExecuteScalarAsync());
            }
        }
    }

    private static readonly (string First, string Check)[] _traces =
    [
        ("SET work_mem = '123kB'", "SELECT current_setting('work_mem') <> '123kB'"),
        ("SELECT set_config('app.secret', 'hidden', false)", "SELECT coalesce(current_setting('app.secret', true), '') = ''"),
        ("SET search_path = pg_catalog", "SELECT current_setting('search_path') LIKE '%public%'"),
        ("CREATE TEMP TABLE leftover (id int)", "SELECT to_regclass('pg_temp.leftover') IS NULL"),
        ("PREPARE leftover AS SELECT 1", "SELECT count(*) = 0 FROM pg_prepared_statements"),
        ("DO $$ BEGIN EXECUTE 'PREPARE leftover AS SELECT 1'; END $$", "SELECT count(*) = 0 FROM pg_prepared_statements"),
        ("SELECT pg_advisory_lock(42)", "SELECT count(*) = 0 FROM pg_locks WHERE locktype = 'advisory'"),
        ("LISTEN news", "SELECT count(*) = 0 FROM pg_listening_channels()"),
        ("DECLARE leftover CURSOR WITH HOLD FOR SELECT 1", "SELECT count(*) = 0 FROM pg_cursors"),
        ("BEGIN; INSERT INTO rows VALUES (1)", "SELECT count(*) = 0 FROM rows"),
        ("BEGIN; INSERT INTO rows VALUES (1); SELECT 1/0", "SELECT count(*) = 0 FROM rows"),
        ("BEGIN; SET LOCAL work_mem = '123kB'; SAVEPOINT s", "SELECT now() = statement_timestamp() AND current_setting('work_mem') <> '123kB'"),
    ];

    /// <summary>One server connection, so the second client certainly gets what the first one has used.</summary>
    [Theory]
    [InlineData(PoolMode.Transaction, false)]
    [InlineData(PoolMode.Transaction, true)]
    [InlineData(PoolMode.Session, false)]
    [InlineData(PoolMode.Session, true)]
    public async Task Nothing_is_left_for_the_next_client(PoolMode mode, bool vanish)
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, mode);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)", "CREATE SEQUENCE counter");
        string? process = null;
        foreach (var (first, check) in _traces)
        {
            using (var one = await gate.RawAsync())
            {
                process ??= await one.AskAsync("SELECT pg_backend_pid()");
                await one.RunAsync(first);
                await LeaveAsync(one);
            }

            using var two = await gate.RawAsync();
            Assert.True(await two.AskAsync(check) == "t", $"Left behind by: {first}");
            Assert.True(await two.AskAsync("SELECT pg_backend_pid()") == process, $"Another connection was used after: {first}\n{gate.Log}");
        }

        using var counting = await gate.RawAsync();
        await counting.RunAsync("SELECT nextval('counter')");
        await LeaveAsync(counting);
        using var asking = await gate.RawAsync();
        Assert.Equal("55000", (await asking.RunAsync("SELECT lastval()")).Single(r => r.Type == 'E').SqlState);

        async Task LeaveAsync(RawClient client)
        {
            if (vanish)
            {
                client.Vanish();
            }
            else
            {
                await client.SendAsync(Terminate());
            }
        }
    }

    /// <summary>
    /// The client disappears after every possible number of bytes: between messages, in the middle of one, in an open
    /// transaction, in a COPY. Whatever is left must never reach the next client.
    /// </summary>
    [Fact]
    public async Task A_client_may_vanish_after_any_byte()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int, note text)");
        byte[] conversation =
        [
            .. Query("BEGIN"), .. Query("SET work_mem = '123kB'"),
            .. Parse("p", "INSERT INTO rows VALUES ($1::int, 'x')"), .. Bind("p", "1"), .. Execute(), .. Flush(), .. Bind("p", "2"), .. Execute(), .. Sync(),
            .. Query("COPY rows FROM STDIN"), .. CopyData("3\tcopy\n"), .. CopyDone(),
            .. Query("SELECT repeat('secret', 5000)"), .. Query("SELECT 1/0"),
        ];

        for (var cut = 1; cut <= conversation.Length; cut++)
        {
            var one = await gate.RawAsync();
            await one.SendAsync(conversation[..cut]);
            if (cut % 3 == 0 && cut >= Query("BEGIN").Length)
            {
                await one.ReadAsync(); // Sometimes the server is already at work.
            }

            if (cut % 2 == 0)
            {
                one.Vanish();
            }
            else
            {
                one.Dispose();
            }

            using var two = await gate.RawAsync();
            var replies = await two.RunAsync($"SELECT {cut}, current_setting('work_mem') = '123kB', (SELECT count(*) FROM rows)");
            Assert.Equal(["T", "D", "C", "Z"], replies.Select(r => $"{r.Type}"));
            Assert.Equal([$"{cut}", "f", "0"], replies[1].Values);
            Assert.True(await gate.CountServersAsync() <= 1);
        }
    }

    [Fact]
    public async Task A_statement_whose_client_vanished_is_stopped_and_never_makes_a_connection_too_many()
    {
        const int Size = 3;
        await using var gate = await TestGate.StartAsync(postgres, Size);
        await gate.RunOnPostgresAsync($"CREATE TABLE door (id int); GRANT ALL ON door TO {PostgresFixture.Role}");
        await using var keeper = new NpgsqlConnection(gate.Direct);
        await keeper.OpenAsync();
        await using var barrier = await keeper.BeginTransactionAsync();
        await RunAsync(keeper, "LOCK TABLE door IN ACCESS EXCLUSIVE MODE");

        // These statements can only end by being cancelled: the table stays locked until the end of the test.
        for (var round = 0; round < 5; round++)
        {
            var clients = await Task.WhenAll(Enumerable.Range(0, Size).Select(_ => gate.RawAsync()));
            await Task.WhenAll(clients.Select(c => c.SendAsync(Query("SELECT count(*) FROM door"))));
            await TestGate.WaitUntil(async () => await gate.AskPostgresAsync<long>(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") == Size,
                () => "all statements are waiting");
            Array.ForEach(clients, c => c.Vanish());

            using var next = await gate.RawAsync();
            Assert.Equal($"{round}", await next.AskAsync($"SELECT {round}"));
            Assert.True(await gate.CountServersAsync() - 1 <= Size);
        }

        await gate.WaitForAsync(p => p.Servers.All(s => s.State == "idle"), "everything is clean");
        Assert.True(gate.Pool.Closed == 0, "Stopped statements should leave their connections usable.\n" + gate.Log);
    }

    /// <summary>
    /// A statement that cannot be stopped. Closing the socket would not end it, and a replacement would be one
    /// connection too many. So its place stays taken until PostgreSQL has really let go.
    /// </summary>
    [Fact]
    public async Task A_connection_that_refuses_to_end_keeps_its_place()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o => o.Pools[0].CleanupTimeout = TimeSpan.FromSeconds(1));
        await using var keeper = new NpgsqlConnection(gate.Direct);
        await keeper.OpenAsync();
        await RunAsync(keeper, "SELECT pg_advisory_lock(1)");
        var stubborn = await gate.RawAsync();
        using var next = await gate.RawAsync();
        gate.Link.HoldCancels(); // They never arrive.
        await stubborn.SendAsync(Query("SELECT pg_advisory_xact_lock(1)"));
        await gate.WaitForAsync(p => p.Servers.Any(s => s.State == "in use"), "the statement runs");
        stubborn.Vanish();
        await next.SendAsync(Query("SELECT 'next'"));
        await gate.WaitForAsync(p => p.Servers.All(s => s.State is "closing" or "in use"), "PoolGate has given up on it");
        for (var i = 0; i < 20; i++)
        {
            Assert.True(await gate.CountServersAsync() - 1 <= 1);
            await Task.Delay(50);
        }

        Assert.Equal(1, gate.Pool.Waiting);
        await RunAsync(keeper, "SELECT pg_advisory_unlock(1)");
        Assert.Contains(await next.ReadToReadyAsync(), r => r.ToString() == "D:next");
    }

    /// <summary>
    /// The COPY has failed and its transaction is over, but the client is still in the middle of sending a row. Bytes
    /// of the next client must not land inside that row.
    /// </summary>
    [Fact]
    public async Task A_connection_is_not_released_in_the_middle_of_a_message()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)");
        using var one = await gate.RawAsync();
        using var two = await gate.RawAsync();
        await one.SendAsync(Query("COPY rows FROM STDIN"));
        Assert.Equal('G', (await one.ReadAsync())!.Type);
        var late = CopyData(new string('9', 100));
        await one.SendAsync(CopyData("not a number\n"), late[..50]);
        Assert.Equal(["22P02", ""], (await one.ReadToReadyAsync()).Select(r => r.SqlState));

        await two.SendAsync(Query("SELECT 'two'"));
        await gate.WaitForAsync(p => p.Waiting == 1, "the second client waits");
        await Task.Delay(300);
        Assert.Equal(1, gate.Pool.Waiting);
        await one.SendAsync(late[50..]);
        Assert.Equal(["T", "D:two", "C:SELECT 1", "Z:I"], (await two.ReadToReadyAsync()).Select(r => r.Type == 'T' ? "T" : r.ToString()));
        Assert.Equal("1", await one.AskAsync("SELECT 1"));
    }

    /// <summary>
    /// The transaction is over, but the release has to wait for the end of a row. The next request comes in the same
    /// packet as that end. It still has to find a clean connection.
    /// </summary>
    [Fact]
    public async Task A_delayed_release_is_not_skipped_when_the_next_request_is_already_there()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)");
        using var client = await gate.RawAsync();
        await client.SendAsync(Query("SET application_name = 'mine'; COMMIT; COPY rows FROM STDIN"));
        while ((await client.ReadAsync())!.Type != 'G')
        {
        }

        var late = CopyData(new string('9', 100));
        await client.SendAsync(CopyData("not a number\n"), late[..50]);
        Assert.Equal("22P02", (await client.ReadToReadyAsync())[0].SqlState);
        await client.SendAsync(late[50..], Query("SELECT current_setting('application_name')"));
        Assert.Contains(await client.ReadToReadyAsync(), r => r.ToString() == "D:poolgate");
    }

    [Fact]
    public async Task A_polite_goodbye_right_after_a_query_does_not_stop_the_query()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)");
        using (var client = await gate.RawAsync())
        {
            await client.SendAsync(Query("INSERT INTO rows SELECT 1 FROM pg_sleep(0.3)"), Terminate());
        }

        using var next = await gate.RawAsync();
        Assert.Equal("1", await next.AskAsync("SELECT count(*) FROM rows"));
    }

    [Fact]
    public async Task Session_mode_keeps_the_state_of_a_client_and_removes_it_afterwards()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, PoolMode.Session);
        using (var one = await gate.RawAsync())
        {
            await one.RunAsync("SET work_mem = '123kB'");
            await one.RunAsync("CREATE TEMP TABLE mine (id int)");
            await one.RunAsync("LISTEN news");
            await one.SendAsync([.. Parse("s", "SELECT 7"), .. Sync()]);
            await one.ReadToReadyAsync();
            Assert.Equal("123kB", await one.AskAsync("SHOW work_mem"));
            Assert.Equal("0", await one.AskAsync("SELECT count(*) FROM mine"));
            await one.SendAsync([.. Bind("s"), .. Execute(), .. Sync()]);
            Assert.Contains(await one.ReadToReadyAsync(), r => r.ToString() == "D:7");
            await gate.RunOnPostgresAsync("NOTIFY news, 'hello'");
            Assert.Equal('A', (await one.ReadAsync())!.Type);
        }

        using var two = await gate.RawAsync();
        Assert.NotEqual("123kB", await two.AskAsync("SHOW work_mem"));
    }

    /// <summary>In transaction mode a driver must not go on believing in a setting that is gone.</summary>
    [Fact]
    public async Task The_client_is_told_when_its_setting_ends_with_the_transaction()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var client = await gate.RawAsync(("TimeZone", "Asia/Karachi"));
        Assert.Equal("Asia/Karachi", client.Settings["TimeZone"]);

        var replies = await client.RunAsync("SET TimeZone = 'Asia/Tokyo'");
        var reported = replies.Where(r => r.Type == 'S').Select(r => System.Text.Encoding.UTF8.GetString(r.Body)).ToArray();
        Assert.Equal(["TimeZone\0Asia/Tokyo\0", "TimeZone\0Asia/Karachi\0"], reported);
        Assert.Equal("Asia/Karachi", await client.AskAsync("SHOW TimeZone"));

        using var other = await gate.RawAsync();
        Assert.NotEqual("Asia/Karachi", await other.AskAsync("SHOW TimeZone"));
    }

    [Fact]
    public async Task Startup_settings_cannot_smuggle_in_sql()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        const string Nasty = "x\\', false), pg_catalog.set_config('work_mem', '123kB";
        using var client = await gate.RawAsync(("application_name", Nasty));
        Assert.Null(client.LoginError);
        Assert.Equal(Nasty, await client.AskAsync("SHOW application_name"));
        Assert.NotEqual("123kB", await client.AskAsync("SHOW work_mem"));

        using var wrongName = await gate.RawAsync(("a'b", "1"));
        Assert.Equal("08P01", wrongName.LoginError!.SqlState);
        using var wrongValue = await gate.RawAsync(("TimeZone", "Mars/Olympus"));
        Assert.Equal("22023", wrongValue.LoginError!.SqlState);
    }

    [Fact]
    public async Task Clients_that_crash_at_random_never_disturb_the_others()
    {
        await using var gate = await TestGate.StartAsync(postgres, 3);
        await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE rows (id int)");
        var wrong = new ConcurrentBag<string>();
        await Task.WhenAll(Enumerable.Range(0, 40).Select(id => Task.Run(async () =>
        {
            var random = new Random(id);
            for (var round = 0; round < 15; round++)
            {
                var client = await gate.RawAsync();
                if (id % 2 == 0)
                {
                    await client.RunAsync("BEGIN; SET work_mem = '123kB'; INSERT INTO rows VALUES (1)");
                    await client.SendAsync(Query($"SELECT 'crashed {id}' FROM generate_series(1, {random.Next(1, 3000)})")[..^random.Next(3)]);
                    client.Vanish();
                    continue;
                }

                using (client)
                {
                    var expected = $"{id}.{round}|f|0";
                    var replies = await client.RunAsync($"SELECT '{id}.{round}', current_setting('work_mem') = '123kB', (SELECT count(*) FROM rows)");
                    var got = string.Join('/', replies.Where(r => r.Type is 'D' or 'E'));
                    if (got != "D:" + expected)
                    {
                        wrong.Add(got);
                    }
                }
            }
        })));
        Assert.Empty(wrong);
        Assert.True(await gate.CountServersAsync() <= 3);
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<T> AskAsync<T>(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync())!;
    }
}
