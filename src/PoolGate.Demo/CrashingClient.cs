using System.Buffers.Binary;
using System.Net.Sockets;
using System.Text;
using PoolGate.Core;

namespace PoolGate.Demo;

/// <summary>A client that can disappear without a goodbye. A normal driver does not allow that.</summary>
internal sealed class CrashingClient
{
    private readonly Socket _socket;

    private CrashingClient(Socket socket) => _socket = socket;

    /// <summary>Logs in and sends a query, but does not wait for the answer.</summary>
    public static async Task<CrashingClient> StartAsync(
        int port, string user, string password, string database, string sql, CancellationToken cancel)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        try
        {
            await socket.ConnectAsync("127.0.0.1", port, cancel);
            await SendAsync(new MessageBuilder().Begin(0).Int32(Frontend.ProtocolVersion3)
                .Text("user").Text(user).Text("database").Text(database)
                .Text("application_name").Text("crashing").Byte(0));
            var scram = new ScramClient(password);
            while (true)
            {
                var header = await ReadAsync(5);
                var body = await ReadAsync(BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(1)) - 4);
                switch (header[0], header[0] == Backend.Authentication ? body[3] : 0)
                {
                    case (Backend.Authentication, 10):
                        var first = Encoding.UTF8.GetBytes(scram.FirstMessage);
                        await SendAsync(new MessageBuilder().Begin(Frontend.Password).Text("SCRAM-SHA-256").Int32(first.Length).Bytes(first));
                        break;
                    case (Backend.Authentication, 11):
                        var answer = scram.Answer(Encoding.UTF8.GetString(body, 4, body.Length - 4));
                        await SendAsync(new MessageBuilder().Begin(Frontend.Password).Bytes(Encoding.UTF8.GetBytes(answer)));
                        break;
                    case (Backend.Error, _):
                        throw new InvalidOperationException("The login failed.");
                    case (Backend.ReadyForQuery, _):
                        await SendAsync(new MessageBuilder().Begin(Frontend.Query).Text(sql));
                        return new CrashingClient(socket);
                }
            }
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        async Task SendAsync(MessageBuilder message) => await socket.SendAsync(message.ToArray(), SocketFlags.None, cancel);

        async Task<byte[]> ReadAsync(int count)
        {
            var bytes = new byte[count];
            for (var filled = 0; filled < count;)
            {
                var part = await socket.ReceiveAsync(bytes.AsMemory(filled), SocketFlags.None, cancel);
                filled += part > 0 ? part : throw new IOException("The connection was closed.");
            }

            return bytes;
        }
    }

    /// <summary>Closes with a reset, as when a process is killed.</summary>
    public void Vanish()
    {
        _socket.LingerState = new LingerOption(true, 0);
        _socket.Dispose();
    }
}
