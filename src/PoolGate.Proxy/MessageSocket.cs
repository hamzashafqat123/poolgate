using System.Buffers.Binary;
using System.Net.Sockets;
using PoolGate.Core;

namespace PoolGate.Proxy;

/// <summary>
/// A socket with one fixed read buffer. Large messages are never collected here: the owner passes them on piece by
/// piece. This is what keeps the memory per connection constant.
/// </summary>
internal sealed class MessageSocket(Socket socket, int bufferSize) : IDisposable
{
    private const int HeaderSize = 5;

    public byte[] Buffer { get; } = GC.AllocateUninitializedArray<byte>(bufferSize);

    /// <summary>The first byte that has not been used yet.</summary>
    public int Position { get; set; }

    public int End { get; private set; }

    /// <summary>Bytes of a started message that have not been read from <see cref="Buffer"/> yet.</summary>
    public long BodyLeft { get; set; }

    public Socket Socket { get; } = socket;

    public int Buffered => End - Position;

    public static Socket Configure(Socket socket)
    {
        socket.NoDelay = true;
        socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
        socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, 30);
        socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, 10);
        return socket;
    }

    /// <summary>Reads more bytes after those already buffered. Returns false at the end of the stream.</summary>
    public async ValueTask<bool> FillAsync(CancellationToken cancel)
    {
        if (Position > 0)
        {
            Buffer.AsSpan(Position, Buffered).CopyTo(Buffer);
            End -= Position;
            Position = 0;
        }

        if (End == Buffer.Length)
        {
            throw new ProtocolException("A message does not fit in the buffer.");
        }

        var count = await Socket.ReceiveAsync(Buffer.AsMemory(End), SocketFlags.None, cancel).ConfigureAwait(false);
        End += count;
        return count > 0;
    }

    /// <summary>Looks at the next header without using it up. The length includes the type byte.</summary>
    public bool TryPeek(out byte type, out long length)
    {
        type = 0;
        length = 0;
        if (Buffered < HeaderSize)
        {
            return false;
        }

        type = Buffer[Position];
        var declared = BinaryPrimitives.ReadInt32BigEndian(Buffer.AsSpan(Position + 1));
        if (declared < 4)
        {
            throw new ProtocolException("A message has an impossible length.");
        }

        length = declared + 1L;
        return true;
    }

    /// <summary>The body of the message at <see cref="Position"/>, as far as it is buffered.</summary>
    public ReadOnlySpan<byte> PeekBody(long length) =>
        Buffer.AsSpan(Position + HeaderSize, (int)Math.Min(length, Buffered) - HeaderSize);

    /// <summary>Steps over a message, or over the part of it that is buffered. The rest is in <see cref="BodyLeft"/>.</summary>
    public void Take(long length)
    {
        var here = (int)Math.Min(length, Buffered);
        Position += here;
        BodyLeft = length - here;
    }

    public void TakeBodyPart()
    {
        var here = (int)Math.Min(BodyLeft, Buffered);
        Position += here;
        BodyLeft -= here;
    }

    /// <summary>Reads one whole message. For logins and commands of the proxy itself, where messages are small.</summary>
    public async ValueTask<(byte Type, byte[] Body)?> ReadMessageAsync(int maxLength, CancellationToken cancel)
    {
        long length;
        byte type;
        while (!TryPeek(out type, out length))
        {
            if (!await FillAsync(cancel).ConfigureAwait(false))
            {
                return null;
            }
        }

        if (length > maxLength)
        {
            throw new ProtocolException("A message is too long.");
        }

        var message = new byte[length];
        return await ReadExactlyAsync(message, cancel).ConfigureAwait(false) ? (type, message[HeaderSize..]) : null;
    }

    /// <summary>Copies the next bytes of the stream. Returns false if the stream ends first.</summary>
    public async ValueTask<bool> ReadExactlyAsync(Memory<byte> target, CancellationToken cancel)
    {
        while (true)
        {
            var here = Math.Min(target.Length, Buffered);
            Buffer.AsMemory(Position, here).CopyTo(target);
            Position += here;
            target = target[here..];
            if (target.IsEmpty)
            {
                return true;
            }

            if (!await FillAsync(cancel).ConfigureAwait(false))
            {
                return false;
            }
        }
    }

    public async ValueTask WriteAsync(ReadOnlyMemory<byte> bytes, CancellationToken cancel)
    {
        while (!bytes.IsEmpty)
        {
            bytes = bytes[await Socket.SendAsync(bytes, SocketFlags.None, cancel).ConfigureAwait(false)..];
        }
    }

    /// <summary>
    /// The other side has closed the connection, or has sent something nobody has read. Does not wait.
    /// </summary>
    public bool HasNews()
    {
        try
        {
            return Buffered > 0 || Socket.Poll(0, SelectMode.SelectRead);
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            return true;
        }
    }

    /// <summary>The other side has closed the connection and everything it sent has been read.</summary>
    public bool IsClosed()
    {
        try
        {
            return Buffered == 0 && Socket.Poll(0, SelectMode.SelectRead) && Socket.Available == 0;
        }
        catch (Exception e) when (e is SocketException or ObjectDisposedException)
        {
            return true;
        }
    }

    public void Dispose() => Socket.Dispose();
}
