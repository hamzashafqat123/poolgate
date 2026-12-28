using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace PoolGate.Tests;

/// <summary>
/// A TCP relay between PoolGate and PostgreSQL. It can cut the byte stream into small pieces, hold back cancel
/// requests, and count what flows.
/// </summary>
public sealed class FaultyLink : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly ConcurrentBag<Socket> _sockets = [];
    private readonly string _host;
    private readonly int _port;
    private long _bytesFromServer;
    private volatile TaskCompletionSource? _cancelGate;
    private int _cancelsHeld;

    public FaultyLink(string host, int port)
    {
        _host = host;
        _port = port;
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = AcceptAsync();
    }

    public int Port { get; }

    /// <summary>The largest piece passed on at once, in both directions.</summary>
    public int PieceSize { get; set; } = 64 * 1024;

    public long BytesFromServer => Interlocked.Read(ref _bytesFromServer);

    /// <summary>Cancel requests that have arrived here but not at PostgreSQL.</summary>
    public int CancelsHeld => Volatile.Read(ref _cancelsHeld);

    public void HoldCancels() => _cancelGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    public void DeliverCancels()
    {
        var gate = _cancelGate;
        _cancelGate = null;
        gate?.SetResult();
    }

    public void Dispose()
    {
        _listener.Dispose();
        foreach (var socket in _sockets)
        {
            socket.Dispose();
        }
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                _ = ConnectAsync(await _listener.AcceptSocketAsync());
            }
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            // Closed.
        }
    }

    private async Task ConnectAsync(Socket client)
    {
        _sockets.Add(client);
        var server = new Socket(SocketType.Stream, ProtocolType.Tcp);
        _sockets.Add(server);
        try
        {
            client.NoDelay = server.NoDelay = true;
            await server.ConnectAsync(_host, _port);
            await Task.WhenAll(CopyAsync(client, server, false), CopyAsync(server, client, true));
        }
        catch (SocketException)
        {
            // PostgreSQL is down.
        }
        finally
        {
            client.Dispose();
            server.Dispose();
        }
    }

    private async Task CopyAsync(Socket from, Socket to, bool fromServer)
    {
        var buffer = new byte[64 * 1024];
        var first = true;
        try
        {
            while (true)
            {
                var count = await from.ReceiveAsync(buffer.AsMemory(0, Math.Clamp(PieceSize, 1, buffer.Length)));
                if (count == 0)
                {
                    break;
                }

                if (fromServer)
                {
                    Interlocked.Add(ref _bytesFromServer, count);
                }
                else if (first && count >= 8 && buffer.AsSpan(4, 4).SequenceEqual<byte>([4, 210, 22, 46]) && _cancelGate is { } gate)
                {
                    Interlocked.Increment(ref _cancelsHeld);
                    await gate.Task;
                    Interlocked.Decrement(ref _cancelsHeld);
                }

                first = false;
                for (var sent = 0; sent < count;)
                {
                    sent += await to.SendAsync(buffer.AsMemory(sent, count - sent));
                }
            }

            to.Shutdown(SocketShutdown.Send);
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            from.Dispose();
            to.Dispose();
        }
    }
}
