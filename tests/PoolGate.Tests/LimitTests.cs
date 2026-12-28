using Npgsql;
using PoolGate.Proxy;
using static PoolGate.Tests.RawClient;

namespace PoolGate.Tests;

/// <summary>What strangers, slow clients and broken clients cannot do.</summary>
[Collection(PostgresFixture.Collection)]
public sealed class LimitTests(PostgresFixture postgres)
{
    private const int Megabyte = 1024 * 1024;

    /// <summary>
    /// 256 MB for a client that does not read. The bytes that PostgreSQL could send are counted outside the proxy,
    /// so only the buffers of the operating system are left to explain them.
    /// </summary>
    [Fact]
    public async Task A_slow_reader_slows_PostgreSQL_down_and_does_not_fill_the_memory()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var client = await gate.RawAsync();
        client.Socket.ReceiveBufferSize = 64 * 1024;
        var before = GC.GetTotalMemory(true);
        await client.SendAsync(Query("SELECT repeat('x', 1048576) FROM generate_series(1, 256)"));
        var stuckAt = await WaitUntilStuckAsync(() => gate.Link.BytesFromServer);
        var grown = GC.GetTotalMemory(true) - before;

        Assert.InRange(stuckAt, 1, 64 * Megabyte);
        Assert.True(grown < 8 * Megabyte, $"The heap grew by {grown} bytes.");

        var rows = 0;
        while (await client.ReadAsync() is { Type: not 'Z' } reply)
        {
            Assert.NotEqual('E', reply.Type);
            rows += reply.Type == 'D' && reply.Values[0].Length == Megabyte ? 1 : 0;
        }

        Assert.Equal(256, rows);
    }

    [Fact]
    public async Task A_fast_sender_is_slowed_down_too()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await gate.RunOnPostgresAsync($"CREATE TABLE door (line text); GRANT ALL ON door TO {PostgresFixture.Role}");
        await using var keeper = new NpgsqlConnection(gate.Direct);
        await keeper.OpenAsync();
        await using var barrier = await keeper.BeginTransactionAsync();
        await using (var command = new NpgsqlCommand("LOCK TABLE door IN ACCESS EXCLUSIVE MODE", keeper))
        {
            await command.ExecuteNonQueryAsync();
        }

        // PostgreSQL waits for the lock and does not read.
        using var client = await gate.RawAsync();
        await client.SendAsync(Query("COPY door FROM STDIN"));
        var sent = 0L;
        const int Rows = 128;
        var row = CopyData(new string('x', Megabyte - 1) + "\n");
        var sending = Task.Run(async () =>
        {
            for (var i = 0; i < Rows; i++)
            {
                await client.SendAsync(row);
                Interlocked.Add(ref sent, row.Length);
            }

            await client.SendAsync(CopyDone());
        });
        var stuckAt = await WaitUntilStuckAsync(() => Interlocked.Read(ref sent));
        Assert.True(stuckAt < 64 * Megabyte, $"{stuckAt} bytes were accepted.");

        await barrier.CommitAsync();
        await sending;
        Assert.Contains(await client.ReadToReadyAsync(), r => r.ToString() == $"C:COPY {Rows}");
    }

    [Fact]
    public async Task Wrong_passwords_and_unknown_names_look_the_same()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o =>
        {
            o.Users["other"] = "other-password";
            o.Pools[0].Users.Add(TestGate.User);
        });
        Assert.Equal("28P01: password authentication failed for user \"tester\"", await LogInAsync(TestGate.User, "wrong", "app"));
        Assert.Equal("28P01: password authentication failed for user \"nobody\"", await LogInAsync("nobody", "wrong", "app"));
        Assert.Equal("28P01: password authentication failed for user \"nobody\"", await LogInAsync("nobody", "", "app"));
        Assert.Equal("3D000: PoolGate has no pool \"missing\" for this user", await LogInAsync(TestGate.User, TestGate.Password, "missing"));
        Assert.Equal("3D000: PoolGate has no pool \"app\" for this user", await LogInAsync("other", "other-password", "app"));
        Assert.Equal(0, await gate.CountServersAsync());

        async Task<string> LogInAsync(string user, string password, string database)
        {
            using var client = await ConnectAsync("127.0.0.1", gate.Port, user, password, database);
            return $"{client.LoginError?.SqlState}: {client.LoginError?.Message}";
        }
    }

    [Fact]
    public async Task Passwords_can_be_given_as_the_verifier_that_PostgreSQL_stores()
    {
        var admin = new NpgsqlConnection(postgres.AdminConnectionString);
        await admin.OpenAsync();
        await using (admin)
        {
            await using var command = new NpgsqlCommand($"SELECT rolpassword FROM pg_authid WHERE rolname = '{PostgresFixture.Role}'", admin);
            var verifier = (string)(await command.ExecuteScalarAsync())!;
            await using var gate = await TestGate.StartAsync(postgres, 1, change: o => o.Users["copied"] = verifier);
            using var client = await ConnectAsync("127.0.0.1", gate.Port, "copied", PostgresFixture.RolePassword, "app");
            Assert.Equal("1", await client.AskAsync("SELECT 1"));
        }
    }

    [Fact]
    public async Task Logs_contain_no_passwords()
    {
        var log = new ListLogger();
        await using var gate = await TestGate.StartAsync(postgres, 1);
        await using var proxy = new ProxyServer(new ProxyOptions
        {
            Port = 0,
            Users = { ["tester"] = "client-secret" },
            Pools = { new PoolOptions { Name = "app", Port = gate.Link.Port, User = PostgresFixture.Role, Password = "server-secret", WaitTimeout = TimeSpan.FromSeconds(5) } },
        }, log);
        proxy.Start();
        using var wrong = await ConnectAsync("127.0.0.1", proxy.Port, "tester", "typed-secret", "app");
        using var right = await ConnectAsync("127.0.0.1", proxy.Port, "tester", "client-secret", "app");
        Assert.NotNull(right.LoginError); // The server refuses the other password.
        Assert.DoesNotContain("secret", right.LoginError.Message, StringComparison.Ordinal);
        await TestGate.WaitUntil(() => Task.FromResult(!log.Lines.IsEmpty), () => "the failure is in the log");
        Assert.DoesNotContain(log.Lines, line => line.Contains("secret", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Connections_that_never_log_in_do_not_keep_others_out()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o =>
        {
            o.MaxPendingLogins = 3;
            o.LoginTimeout = TimeSpan.FromSeconds(2);
        });
        var silent = await Task.WhenAll(Enumerable.Range(0, 9).Select(_ => OpenAsync("127.0.0.1", gate.Port)));
        for (var i = 0; i < 5; i++)
        {
            Assert.True(gate.Proxy.Snapshot().PendingLogins <= 3);
            await Task.Delay(20);
        }

        // On a stalled machine this login can run out of time as well, so it may try again.
        await TestGate.WaitUntil(async () =>
        {
            using var client = await gate.RawAsync();
            return client.ProcessId != 0 && await client.AskAsync("SELECT 1") == "1";
        }, () => "a login");
        Array.ForEach(silent, c => c.Dispose());
    }

    [Fact]
    public async Task One_client_too_many_is_told_so()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o => o.MaxClients = 1);
        using var one = await gate.RawAsync();
        using var two = await gate.RawAsync();
        Assert.Equal("53300", two.LoginError!.SqlState);
        Assert.Equal("1", await one.AskAsync("SELECT 1"));
    }

    [Fact]
    public async Task Broken_or_unsupported_messages_end_only_their_own_connection()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o => o.MaxMessageBytes = 100_000);
        using var witness = await gate.RawAsync();

        // Before the login.
        foreach (var bytes in new byte[][]
        {
            [0x7F, 0xFF, 0xFF, 0xFF, 0, 3, 0, 0],
            [0xFF, 0xFF, 0xFF, 0xFF, 0, 3, 0, 0],
            [0, 0, 0, 9, 0, 3, 0, 0, (byte)'u'],
            Message('\0', 196608, '\0'),
            Message('\0', 131072, '\0'),
            Message('\0', 196608, "user", "tester", "options", "-c work_mem=1MB", '\0'),
            Message('\0', 196608, "user", "tester", "replication", "database", '\0'),
            [.. "GET / HTTP/1.1\r\n\r\n"u8],
        })
        {
            using var stranger = await OpenAsync("127.0.0.1", gate.Port);
            await stranger.SendAsync(bytes);
            Assert.Equal('E', (await stranger.ReadAsync())!.Type);
            Assert.Null(await stranger.ReadAsync());
        }

        // After it.
        foreach (var (bytes, state) in new (byte[], string)[]
        {
            ([(byte)'Q', 0xFF, 0xFF, 0xFF, 0xFF], "08P01"),
            ([(byte)'Q', 0, 0, 0, 3], "08P01"),
            ([(byte)'Q', 0x40, 0, 0, 0], "54000"),
            (Message('p', "again"), "08P01"),
            (Message('!', "what"), "08P01"),
            (Message('B', "no end"u8.ToArray()), "08P01"),
            ([.. Parse("", "COPY rows FROM STDIN"), .. Bind(""), .. Execute(), .. Sync(), .. CopyData("1\n"), .. Sync()], "0A000"),
        })
        {
            await PostgresFixture.RunAsync(gate.Direct, "CREATE TABLE IF NOT EXISTS rows (id int)");
            using var client = await gate.RawAsync();
            await client.SendAsync(bytes);
            var replies = new List<Reply>();
            while (await client.ReadAsync() is { } reply)
            {
                replies.Add(reply);
            }

            Assert.Contains(replies, r => r.SqlState == state || (state == "0A000" && r.Message.Contains("session pooling", StringComparison.Ordinal)));
            Assert.Equal("1", await witness.AskAsync("SELECT 1"));
        }
    }

    [Fact]
    public async Task Encryption_is_declined_and_newer_protocols_are_negotiated()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var client = await OpenAsync("127.0.0.1", gate.Port);
        foreach (var request in new[] { 80877103, 80877104 })
        {
            await client.SendAsync(Message('\0', request));
            var answer = new byte[1];
            await client.Socket.ReceiveAsync(answer);
            Assert.Equal((byte)'N', answer[0]);
        }

        await client.LogInAsync(TestGate.User, TestGate.Password, "app");
        Assert.Equal("1", await client.AskAsync("SELECT 1"));

        var direct = new NpgsqlConnectionStringBuilder(gate.Direct);
        using var original = await OpenAsync(direct.Host!, direct.Port);
        using var modern = await OpenAsync("127.0.0.1", gate.Port);
        foreach (var modernClient in new[] { original, modern })
        {
            await modernClient.SendAsync(Message('\0', 196610, "user", PostgresFixture.Role, "_pq_.something", "1", '\0'));
        }

        var expected = (await original.ReadAsync())!;
        Assert.Equal('v', expected.Type);
        Assert.Equal(expected.ToString(), (await modern.ReadAsync())!.ToString());
    }

    /// <summary>Waits until the number has stopped growing. If the machine stalls, it only stops too early, at a smaller number.</summary>
    private static async Task<long> WaitUntilStuckAsync(Func<long> count)
    {
        var last = -1L;
        for (var same = 0; same < 10;)
        {
            await Task.Delay(100);
            var now = count();
            same = now == last && now > 0 ? same + 1 : 0;
            last = now;
        }

        return last;
    }
}
