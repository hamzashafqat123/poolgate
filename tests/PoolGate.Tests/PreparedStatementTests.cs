using Npgsql;
using static PoolGate.Tests.RawClient;

namespace PoolGate.Tests;

/// <summary>Prepared statements in transaction mode, where every transaction can run on another connection.</summary>
[Collection(PostgresFixture.Collection)]
public sealed class PreparedStatementTests(PostgresFixture postgres)
{
    [Theory]
    [InlineData("")]
    [InlineData("Max Auto Prepare=5;Auto Prepare Min Usages=1")]
    [InlineData("Pooling=true;Maximum Pool Size=20")]
    [InlineData("Pooling=true;Maximum Pool Size=20;Max Auto Prepare=5;Auto Prepare Min Usages=1")]
    public async Task Npgsql_works_with_and_without_its_own_pool_and_automatic_preparing(string settings)
    {
        await using var gate = await TestGate.StartAsync(postgres, 3);
        await using var source = NpgsqlDataSource.Create(gate.Pooled + ";" + settings);

        // Every client gives its statement the same name in the protocol, but other SQL.
        await Task.WhenAll(Enumerable.Range(0, 20).Select(id => Task.Run(async () =>
        {
            for (var visit = 0; visit < 3; visit++)
            {
                await using var connection = await source.OpenConnectionAsync();
                await using var explicitly = new NpgsqlCommand($"SELECT {id} * 1000 + $1", connection) { Parameters = { new() { Value = 0 } } };
                await explicitly.PrepareAsync();
                for (var i = 0; i < 10; i++)
                {
                    explicitly.Parameters[0].Value = i;
                    Assert.Equal((id * 1000) + i, await explicitly.ExecuteScalarAsync());
                    await using var automatically = new NpgsqlCommand($"SELECT 'client {id}: ' || $1", connection) { Parameters = { new() { Value = $"{i}" } } };
                    Assert.Equal($"client {id}: {i}", await automatically.ExecuteScalarAsync());
                }
            }
        })));
        Assert.True(await gate.CountServersAsync() <= 3);
    }

    [Fact]
    public async Task Statements_follow_the_client_to_another_connection()
    {
        await using var gate = await TestGate.StartAsync(postgres, 2);
        using var client = await gate.RawAsync();
        using var one = await gate.RawAsync();
        using var two = await gate.RawAsync();
        await client.SendAsync([.. Parse("s", "SELECT $1::int + 1, pg_backend_pid()"), .. Parse("", "SELECT 'unnamed ' || $1"), .. Sync()]);
        await client.ReadToReadyAsync();

        var last = "";
        for (var i = 0; i < 6; i++)
        {
            var holder = await OccupyAsync(last);
            await client.SendAsync([.. Bind("s", $"{i}"), .. Execute(), .. Bind("", $"{i}"), .. Execute(), .. Sync()]);
            var rows = (await client.ReadToReadyAsync()).Where(r => r.Type == 'D').ToArray();
            Assert.Equal($"{i + 1}", rows[0].Values[0]);
            Assert.Equal($"unnamed {i}", rows[1].Values[0]);
            Assert.NotEqual(last, rows[0].Values[1]);
            last = rows[0].Values[1];
            await holder.RunAsync("COMMIT");
        }

        // One of the two connections is the one that the client had last. Holds exactly that one.
        async Task<RawClient> OccupyAsync(string process)
        {
            await one.RunAsync("BEGIN");
            if (process.Length == 0 || await one.AskAsync("SELECT pg_backend_pid()") == process)
            {
                return one;
            }

            await two.RunAsync("BEGIN");
            Assert.Equal(process, await two.AskAsync("SELECT pg_backend_pid()"));
            await one.RunAsync("COMMIT");
            return two;
        }
    }

    [Fact]
    public async Task Names_behave_as_on_one_connection()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var client = await gate.RawAsync();
        await ExpectAsync([.. Parse("s", "SELECT 1"), .. Sync()], "1:", "Z:I");
        await ExpectAsync([.. Parse("s", "SELECT 2"), .. Sync()], "E:42P05:prepared statement \"s\" already exists", "Z:I");
        await ExpectAsync([.. Bind("s"), .. Execute(), .. Sync()], "2:", "D:1", "C:SELECT 1", "Z:I");
        await ExpectAsync([.. Close("s"), .. Sync()], "3:", "Z:I");
        await ExpectAsync([.. Bind("s"), .. Execute(), .. Sync()], "E:26000:prepared statement \"s\" does not exist", "Z:I");

        // A statement whose Parse failed, or was skipped because of an earlier error, does not exist.
        await ExpectAsync([.. Parse("t", "SELECT nothing_here"), .. Parse("u", "SELECT 3"), .. Sync()],
            "E:42703:column \"nothing_here\" does not exist", "Z:I");
        await ExpectAsync([.. Bind("u"), .. Sync()], "E:26000:prepared statement \"u\" does not exist", "Z:I");

        // DISCARD ALL removes what was there, and not what comes after it in the same packet.
        await ExpectAsync([.. Parse("v", "SELECT 4"), .. Sync()], "1:", "Z:I");
        await ExpectAsync([.. Query("DISCARD ALL"), .. Parse("w", "SELECT 5"), .. Sync()], "C:DISCARD ALL", "Z:I");
        await ExpectAsync([], "1:", "Z:I");
        await ExpectAsync([.. Bind("v"), .. Sync()], "E:26000:prepared statement \"v\" does not exist", "Z:I");
        await ExpectAsync([.. Bind("w"), .. Execute(), .. Sync()], "2:", "D:5", "C:SELECT 1", "Z:I");
        await ExpectAsync(Query("DEALLOCATE \"w\""), "C:DEALLOCATE", "Z:I");
        await ExpectAsync([.. Parse("w", "SELECT 6"), .. Sync()], "1:", "Z:I");

        async Task ExpectAsync(byte[] messages, params string[] replies)
        {
            await client.SendAsync(messages);
            Assert.Equal(replies, (await client.ReadToReadyAsync()).Select(r => r.ToString()));
        }
    }

    /// <summary>The text is the same, but the meaning depends on settings of the client that prepared it.</summary>
    [Fact]
    public async Task A_statement_is_never_shared_between_clients()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1);
        using var european = await gate.RawAsync(("DateStyle", "ISO, DMY"));
        using var american = await gate.RawAsync(("DateStyle", "ISO, MDY"));
        foreach (var client in new[] { european, american })
        {
            await client.SendAsync([.. Parse("d", "SELECT '02/03/2026'::date"), .. Sync()]);
            await client.ReadToReadyAsync();
        }

        Assert.Equal("D:2026-03-02", await UseAsync(european));
        Assert.Equal("D:2026-02-03", await UseAsync(american));
        Assert.Equal("D:2026-03-02", await UseAsync(european));

        static async Task<string> UseAsync(RawClient client)
        {
            await client.SendAsync([.. Bind("d"), .. Execute(), .. Sync()]);
            return (await client.ReadToReadyAsync()).Single(r => r.Type == 'D').ToString();
        }
    }

    [Fact]
    public async Task A_client_cannot_store_statements_without_limit()
    {
        await using var gate = await TestGate.StartAsync(postgres, 1, change: o => o.MaxStatementBytesPerClient = 50_000);
        using var client = await gate.RawAsync();
        var sql = $"SELECT '{new string('x', 1000)}'";
        List<Reply> replies = [];
        for (var i = 0; i < 100 && replies.All(r => r.Type != 'E'); i++)
        {
            await client.SendAsync([.. Parse($"s{i}", sql), .. Sync()]);
            replies = await client.ReadToReadyAsync();
        }

        Assert.Equal("54000", replies.Single(r => r.Type == 'E').SqlState);
        using var next = await gate.RawAsync();
        Assert.Equal("1", await next.AskAsync("SELECT 1"));
    }
}
