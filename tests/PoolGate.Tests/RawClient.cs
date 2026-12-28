using System.Buffers.Binary;
using System.Net.Sockets;
using System.Text;
using PoolGate.Core;

namespace PoolGate.Tests;

/// <summary>One message from the server.</summary>
public sealed record Reply(char Type, byte[] Body)
{
    /// <summary>The first text in it, such as the tag of a finished command.</summary>
    public string Text => Encoding.UTF8.GetString(Body).Split('\0')[0];

    public string SqlState => Field('C');

    public string Message => Field('M');

    public string[] Values
    {
        get
        {
            var values = new List<string>();
            var at = 2;
            while (at < Body.Length)
            {
                var length = BinaryPrimitives.ReadInt32BigEndian(Body.AsSpan(at));
                values.Add(length < 0 ? "null" : Encoding.UTF8.GetString(Body, at + 4, length));
                at += 4 + Math.Max(0, length);
            }

            return [.. values];
        }
    }

    public override string ToString() => Type switch
    {
        'E' or 'N' => $"{Type}:{SqlState}:{Message}",
        'D' => $"D:{string.Join('|', Values)}",
        'Z' or 'C' => $"{Type}:{Text}",
        _ => $"{Type}:{Convert.ToHexString(Body)}",
    };

    private string Field(char name) =>
        Encoding.UTF8.GetString(Body).Split('\0').FirstOrDefault(f => f.Length > 0 && f[0] == name)?[1..] ?? "";
}

/// <summary>A client that builds every byte by itself, so that it can also do what a good driver never does.</summary>
public sealed class RawClient : IDisposable
{
    private readonly byte[] _buffer = new byte[64 * 1024];
    private int _from;
    private int _to;

    private RawClient(Socket socket) => Socket = socket;

    public Socket Socket { get; }

    public int ProcessId { get; private set; }

    public int Secret { get; private set; }

    public Dictionary<string, string> Settings { get; } = [];

    /// <summary>Errors received instead of a login.</summary>
    public Reply? LoginError { get; private set; }

    public static async Task<RawClient> ConnectAsync(
        string host, int port, string user, string password, string database, params (string Name, string Value)[] settings)
    {
        var client = await OpenAsync(host, port);
        await client.LogInAsync(user, password, database, settings);
        return client;
    }

    /// <summary>Only the TCP connection.</summary>
    public static async Task<RawClient> OpenAsync(string host, int port)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await socket.ConnectAsync(host, port);
        return new RawClient(socket);
    }

    // ---- Messages as bytes ----

    public static byte[] Message(char type, params object[] parts)
    {
        var body = new List<byte>();
        foreach (var part in parts)
        {
            body.AddRange(part switch
            {
                string text => [.. Encoding.UTF8.GetBytes(text), 0],
                byte[] bytes => bytes,
                short number => [(byte)(number >> 8), (byte)number],
                int number => [(byte)(number >> 24), (byte)(number >> 16), (byte)(number >> 8), (byte)number],
                char letter => new[] { (byte)letter },
                _ => throw new ArgumentException("Unknown kind of part."),
            });
        }

        var message = new byte[body.Count + 4 + (type == '\0' ? 0 : 1)];
        if (type != '\0')
        {
            message[0] = (byte)type;
        }

        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(message.Length - body.Count - 4), body.Count + 4);
        body.CopyTo(message, message.Length - body.Count);
        return message;
    }

    public static byte[] Query(string sql) => Message('Q', sql);

    public static byte[] Parse(string name, string sql) => Message('P', name, sql, (short)0);

    /// <summary>Text parameters, text results.</summary>
    public static byte[] Bind(string statement, params string[] values) => Message('B',
        [.. new object[] { "", statement, (short)0, (short)values.Length },
         .. values.SelectMany(v => new object[] { Encoding.UTF8.GetByteCount(v), Encoding.UTF8.GetBytes(v) }), (short)0]);

    public static byte[] DescribeStatement(string name) => Message('D', 'S', name);

    public static byte[] DescribePortal() => Message('D', 'P', "");

    public static byte[] Execute(int maxRows = 0) => Message('E', "", maxRows);

    public static byte[] Close(string statement) => Message('C', 'S', statement);

    public static byte[] Sync() => Message('S');

    public static byte[] Flush() => Message('H');

    public static byte[] CopyData(string text) => Message('d', Encoding.UTF8.GetBytes(text));

    public static byte[] CopyDone() => Message('c');

    public static byte[] CopyFail() => Message('f', "stopped by the test");

    public static byte[] Terminate() => Message('X');

    /// <summary>Parse, Bind, Execute and Sync with the unnamed statement.</summary>
    public static byte[] Extended(string sql) => [.. Parse("", sql), .. Bind(""), .. Execute(), .. Sync()];

    // ---- Talking ----

    public async Task SendAsync(params byte[][] messages)
    {
        ReadOnlyMemory<byte> bytes = messages.SelectMany(m => m).ToArray();
        while (!bytes.IsEmpty)
        {
            bytes = bytes[await Socket.SendAsync(bytes)..];
        }
    }

    /// <summary>The next message, without notices. Null at the end of the connection.</summary>
    public async Task<Reply?> ReadAsync()
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(TestGate.Patience));
        try
        {
            while (true)
            {
                var header = await TakeAsync(5, limit.Token);
                var body = await TakeAsync(BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1)) - 4, limit.Token);
                if (header[0] != 'N')
                {
                    return new Reply((char)header[0], body);
                }
            }
        }
        catch (OperationCanceledException)
        {
            throw new TimeoutException($"No reply within {TestGate.Patience} s.");
        }
        catch (Exception e) when (e is SocketException or EndOfStreamException)
        {
            return null;
        }
    }

    /// <summary>Everything up to and including the next ReadyForQuery, or the end of the connection.</summary>
    public async Task<List<Reply>> ReadToReadyAsync()
    {
        var replies = new List<Reply>();
        while (await ReadAsync() is { } reply)
        {
            replies.Add(reply);
            if (reply.Type == 'Z')
            {
                break;
            }
        }

        return replies;
    }

    /// <summary>Runs a simple query and returns its replies.</summary>
    public async Task<List<Reply>> RunAsync(string sql)
    {
        await SendAsync(Query(sql));
        return await ReadToReadyAsync();
    }

    /// <summary>Runs a query that must work, and returns the first value.</summary>
    public async Task<string> AskAsync(string sql)
    {
        var replies = await RunAsync(sql);
        Assert.DoesNotContain(replies, r => r.Type == 'E');
        return replies.First(r => r.Type == 'D').Values[0];
    }

    /// <summary>Disappears without a word: the other side sees a reset connection.</summary>
    public void Vanish()
    {
        Socket.LingerState = new LingerOption(true, 0);
        Socket.Dispose();
    }

    public void Dispose() => Socket.Dispose();

    public async Task LogInAsync(string user, string password, string database, params (string Name, string Value)[] settings)
    {
        await SendAsync(Message('\0', [196608, "user", user, "database", database,
            .. settings.SelectMany(s => new object[] { s.Name, s.Value }), '\0']));
        ScramClient scram = new(password);
        while (await ReadAsync() is { } reply)
        {
            switch (reply.Type)
            {
                case 'R' when reply.Body[3] == 10:
                    var first = Encoding.UTF8.GetBytes(scram.FirstMessage);
                    await SendAsync(Message('p', "SCRAM-SHA-256", first.Length, first));
                    break;
                case 'R' when reply.Body[3] == 11:
                    await SendAsync(Message('p', Encoding.UTF8.GetBytes(scram.Answer(Encoding.UTF8.GetString(reply.Body, 4, reply.Body.Length - 4)))));
                    break;
                case 'S':
                    var parts = Encoding.UTF8.GetString(reply.Body).Split('\0');
                    Settings[parts[0]] = parts[1];
                    break;
                case 'K':
                    ProcessId = BinaryPrimitives.ReadInt32BigEndian(reply.Body);
                    Secret = BinaryPrimitives.ReadInt32BigEndian(reply.Body.AsSpan(4));
                    break;
                case 'E':
                    LoginError = reply;
                    return;
                case 'Z':
                    return;
            }
        }
    }

    /// <summary>What Ctrl+C in psql does: a second connection that names the first. Waits until it has been dealt with.</summary>
    public static async Task CancelAsync(int port, int processId, int secret)
    {
        using var client = await OpenAsync("127.0.0.1", port);
        await client.SendAsync(Message('\0', 80877102, processId, secret));
        Assert.Null(await client.ReadAsync());
    }

    private async Task<byte[]> TakeAsync(int count, CancellationToken cancel)
    {
        var result = new byte[count];
        for (var filled = 0; filled < count;)
        {
            if (_from == _to)
            {
                _from = 0;
                _to = await Socket.ReceiveAsync(_buffer, SocketFlags.None, cancel);
                if (_to == 0)
                {
                    throw new EndOfStreamException();
                }
            }

            var part = Math.Min(count - filled, _to - _from);
            _buffer.AsSpan(_from, part).CopyTo(result.AsSpan(filled));
            _from += part;
            filled += part;
        }

        return result;
    }
}
