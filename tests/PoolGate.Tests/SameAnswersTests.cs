using static PoolGate.Tests.RawClient;

namespace PoolGate.Tests;

/// <summary>A client must get the same bytes through PoolGate as directly from PostgreSQL.</summary>
[Collection(PostgresFixture.Collection)]
public sealed class SameAnswersTests(PostgresFixture postgres)
{
    private const string Setup = "CREATE TABLE items (id int PRIMARY KEY, name text)";

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(13)]
    [InlineData(64)]
    [InlineData(1000)]
    [InlineData(64 * 1024)]
    public async Task Packets_of_every_size_give_the_same_replies(int piece)
    {
        await using var gate = await TestGate.StartAsync(postgres, size: 1);
        await PostgresFixture.RunAsync(gate.Direct, Setup);

        // Everything at once: simple, extended, failed and COPY requests in one long pipeline.
        byte[] conversation =
        [
            .. Query("SELECT 1; SELECT 'two'; INSERT INTO items VALUES (1, 'a')"),
            .. Extended("SELECT id, name FROM items"),
            .. Parse("s1", "SELECT $1::int + 1"), .. DescribeStatement("s1"), .. Sync(),
            .. Bind("s1", "41"), .. DescribePortal(), .. Execute(), .. Sync(),
            .. Bind("s1", "not a number"), .. Execute(), .. Bind("s1", "1"), .. Execute(), .. Sync(),
            .. Query(""),
            .. Query("SELECT 1/0"),
            .. Query("COPY items FROM STDIN"), .. CopyData("2\tb\n3\tc\n"), .. CopyData("4\td\n"), .. CopyDone(),
            .. Query("COPY items FROM STDIN"), .. CopyData("bad"), .. CopyDone(),
            .. Query("COPY items TO STDOUT"),
            .. Query("SELECT repeat('x', 40000)"),
            .. Parse("", "SELECT generate_series(1, 5)"), .. Bind(""), .. Execute(2), .. Execute(2), .. Execute(0), .. Sync(),
            .. Query("BEGIN"), .. Query("DELETE FROM items"), .. Query("ROLLBACK"),
            .. Close("s1"), .. Bind("s1", "1"), .. Sync(),
            .. Query("SELECT 'the end'"),
        ];

        var expected = await PlayAsync(await gate.RawDirectAsync(), conversation, conversation.Length);
        await gate.RunOnPostgresAsync("TRUNCATE items");
        gate.Link.PieceSize = piece;
        var actual = await PlayAsync(await gate.RawAsync(), conversation, piece);

        Assert.Equal(expected, actual);
        Assert.Equal("D:the end", actual[^3]);
        Assert.Contains(actual, line => line.StartsWith("E:22P02", StringComparison.Ordinal));
    }

    /// <summary>
    /// Random pipelines with errors, transactions, COPY and prepared statements in every order. This checks the
    /// account of open replies against PostgreSQL itself.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task Random_pipelines_give_the_same_replies(int seed)
    {
        await using var gate = await TestGate.StartAsync(postgres, size: 1);
        await PostgresFixture.RunAsync(gate.Direct, Setup);
        for (var round = 0; round < 60; round++)
        {
            var random = new Random((seed * 1000) + round);
            byte[] conversation = [.. Enumerable.Range(0, 25).SelectMany(_ => RandomRequest(random)), .. Query("ROLLBACK"), .. Query("SELECT 'the end'")];
            await gate.RunOnPostgresAsync("TRUNCATE items");
            var expected = await PlayAsync(await gate.RawDirectAsync(), conversation, conversation.Length);
            await gate.RunOnPostgresAsync("TRUNCATE items");
            var actual = await PlayAsync(await gate.RawAsync(), conversation, random.Next(1, 400));

            Assert.True(expected.SequenceEqual(actual),
                $"Seed {seed}, round {round}\nexpected\n{string.Join('\n', expected)}\nactual\n{string.Join('\n', actual)}");
        }

        await gate.WaitForAsync(p => p.Servers.All(s => s.State == "idle"), "the connection is free again");
        Assert.True(gate.Pool.Closed == 0, "A connection had to be closed, so the replies were not counted correctly.");
    }

    [Fact]
    public async Task Hundreds_of_pipelined_requests_are_answered_in_order()
    {
        await using var gate = await TestGate.StartAsync(postgres, size: 2);
        using var client = await gate.RawAsync();
        const int Requests = 6000;

        // More than PoolGate keeps account of at once, without a single Sync, so it also has to slow the sender down.
        var sending = client.SendAsync([.. Enumerable.Range(0, Requests).Select(i =>
            (byte[])[.. Parse("", $"SELECT {i}"), .. Bind(""), .. Execute()]), Sync()]);
        var replies = await client.ReadToReadyAsync();
        await sending;
        Assert.Equal(Enumerable.Range(0, Requests).Select(i => $"{i}"), replies.Where(r => r.Type == 'D').Select(r => r.Values[0]));
    }

    private static byte[] RandomRequest(Random random)
    {
        var name = $"s{random.Next(3)}";
        var id = random.Next(5);
        return random.Next(16) switch
        {
            0 => Query($"SELECT {id}"),
            1 => Query($"INSERT INTO items VALUES ({id}, 'q')"),
            2 => Query("BEGIN"),
            3 => Query(random.Next(2) == 0 ? "COMMIT" : "ROLLBACK"),
            4 => Query("SELECT no_such_column"),
            5 => [.. Parse(name, $"SELECT $1::int + {id}"), .. Sync()],
            6 => [.. Bind(name, $"{id}"), .. DescribePortal(), .. Execute(), .. Sync()],
            7 => [.. Close(name), .. Sync()],
            8 => [.. Parse(name, "SELECT $1::int * 2"), .. Bind(name, "x"), .. Execute(), .. Close(name), .. Sync()],
            9 => [.. Close(name), .. Parse(name, "SELECT $1::int * 3"), .. Bind(name, "2"), .. Execute(), .. Sync()],
            10 => [.. Query("COPY items FROM STDIN"), .. CopyData($"{id}\tcopy\n"), .. CopyDone()],
            11 => [.. Query("COPY items FROM STDIN"), .. CopyData("x\n"), .. CopyData("y\n"), .. random.Next(2) == 0 ? CopyDone() : CopyFail()],
            12 => [.. Parse("", "COPY items FROM STDIN"), .. Bind(""), .. Execute(), .. CopyData($"{id}\te\n"), .. CopyDone(), .. Sync()],
            13 => [.. CopyData("nobody asked"), .. CopyDone(), .. Extended("SELECT count(*) FROM items")],
            14 => [.. Parse("", $"INSERT INTO items VALUES ({id}, 'p')"), .. Bind(""), .. Execute(), .. Bind(name, "1"), .. Execute(), .. Sync()],
            _ => Query(random.Next(4) switch
            {
                0 => "DEALLOCATE ALL",
                1 => $"DEALLOCATE {name}",
                2 => "SELECT 1; SELECT 1/0; SELECT 2",
                _ => "",
            }),
        };
    }

    /// <summary>Sends the bytes in pieces while reading, and writes down all replies until the last answer.</summary>
    private static async Task<List<string>> PlayAsync(RawClient client, byte[] conversation, int piece)
    {
        using (client)
        {
            var sending = Task.Run(async () =>
            {
                foreach (var part in conversation.Chunk(piece))
                {
                    await client.SendAsync(part);
                }
            });
            var lines = new List<string>();
            var last = false;
            while (await client.ReadAsync() is { } reply)
            {
                lines.Add(reply.ToString());
                last |= reply.Type == 'D' && reply.Values[0] == "the end";
                if (last && reply.Type == 'Z')
                {
                    break;
                }
            }

            await sending;
            return lines;
        }
    }
}
