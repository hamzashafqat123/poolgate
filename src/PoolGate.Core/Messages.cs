using System.Buffers.Binary;
using System.Text;

namespace PoolGate.Core;

/// <summary>Message types that a client sends.</summary>
public static class Frontend
{
    public const byte Bind = (byte)'B';
    public const byte Close = (byte)'C';
    public const byte CopyData = (byte)'d';
    public const byte CopyDone = (byte)'c';
    public const byte CopyFail = (byte)'f';
    public const byte Describe = (byte)'D';
    public const byte Execute = (byte)'E';
    public const byte Flush = (byte)'H';
    public const byte FunctionCall = (byte)'F';
    public const byte Parse = (byte)'P';
    public const byte Password = (byte)'p';
    public const byte Query = (byte)'Q';
    public const byte Sync = (byte)'S';
    public const byte Terminate = (byte)'X';

    public const int ProtocolVersion3 = 3 << 16;
    public const int CancelRequest = (1234 << 16) | 5678;
    public const int SslRequest = (1234 << 16) | 5679;
    public const int GssEncryptionRequest = (1234 << 16) | 5680;
}

/// <summary>Message types that PostgreSQL sends.</summary>
public static class Backend
{
    public const byte Authentication = (byte)'R';
    public const byte BackendKeyData = (byte)'K';
    public const byte BindComplete = (byte)'2';
    public const byte CloseComplete = (byte)'3';
    public const byte CommandComplete = (byte)'C';
    public const byte CopyData = (byte)'d';
    public const byte CopyDone = (byte)'c';
    public const byte CopyInResponse = (byte)'G';
    public const byte CopyOutResponse = (byte)'H';
    public const byte DataRow = (byte)'D';
    public const byte EmptyQuery = (byte)'I';
    public const byte Error = (byte)'E';
    public const byte FunctionCallResponse = (byte)'V';
    public const byte NegotiateProtocolVersion = (byte)'v';
    public const byte NoData = (byte)'n';
    public const byte Notice = (byte)'N';
    public const byte Notification = (byte)'A';
    public const byte ParameterDescription = (byte)'t';
    public const byte ParameterStatus = (byte)'S';
    public const byte ParseComplete = (byte)'1';
    public const byte PortalSuspended = (byte)'s';
    public const byte ReadyForQuery = (byte)'Z';
    public const byte RowDescription = (byte)'T';
}

/// <summary>One side broke the wire protocol. The connection cannot be used any more.</summary>
public sealed class ProtocolException(string message) : Exception(message);

/// <summary>Builds messages: a type byte, a length that counts itself, and a body.</summary>
public sealed class MessageBuilder
{
    // Refuses text that is not valid instead of changing it silently.
    public static readonly UTF8Encoding Utf8 = new(false, true);

    private readonly MemoryStream _bytes = new();
    private int _lengthAt = -1;

    /// <summary>Starts a message. Type 0 is for startup packets, which have no type byte.</summary>
    public MessageBuilder Begin(byte type)
    {
        End();
        if (type != 0)
        {
            _bytes.WriteByte(type);
        }

        _lengthAt = (int)_bytes.Length;
        return Int32(0);
    }

    public MessageBuilder Byte(byte value)
    {
        _bytes.WriteByte(value);
        return this;
    }

    public MessageBuilder Int16(short value)
    {
        Span<byte> number = stackalloc byte[2];
        BinaryPrimitives.WriteInt16BigEndian(number, value);
        _bytes.Write(number);
        return this;
    }

    public MessageBuilder Int32(int value)
    {
        Span<byte> number = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(number, value);
        _bytes.Write(number);
        return this;
    }

    public MessageBuilder Bytes(ReadOnlySpan<byte> value)
    {
        _bytes.Write(value);
        return this;
    }

    /// <summary>Text with a zero byte at the end.</summary>
    public MessageBuilder Text(string value) => Bytes(Utf8.GetBytes(value)).Byte(0);

    public byte[] ToArray()
    {
        End();
        return _bytes.ToArray();
    }

    /// <summary>An ErrorResponse. ERROR ends a statement, FATAL ends the connection.</summary>
    public MessageBuilder Error(string severity, string code, string message) =>
        Begin(Backend.Error)
            .Byte((byte)'S').Text(severity).Byte((byte)'V').Text(severity)
            .Byte((byte)'C').Text(code).Byte((byte)'M').Text(message).Byte(0);

    public MessageBuilder ReadyForQuery(char status = 'I') => Begin(Backend.ReadyForQuery).Byte((byte)status);

    private void End()
    {
        if (_lengthAt >= 0)
        {
            BinaryPrimitives.WriteInt32BigEndian(
                _bytes.GetBuffer().AsSpan(_lengthAt), (int)_bytes.Length - _lengthAt);
            _lengthAt = -1;
        }
    }
}

/// <summary>Reads the parts of a message body and checks every bound.</summary>
public ref struct BodyReader(ReadOnlySpan<byte> body)
{
    private ReadOnlySpan<byte> _rest = body;

    public readonly bool AtEnd => _rest.IsEmpty;

    public byte Byte() => Take(1)[0];

    public int Int32() => BinaryPrimitives.ReadInt32BigEndian(Take(4));

    public ReadOnlySpan<byte> Rest() => Take(_rest.Length);

    public ReadOnlySpan<byte> TextBytes()
    {
        var length = _rest.IndexOf((byte)0);
        if (length < 0)
        {
            throw new ProtocolException("A text in a message has no end.");
        }

        var text = Take(length);
        Take(1);
        return text;
    }

    public string Text()
    {
        try
        {
            return MessageBuilder.Utf8.GetString(TextBytes());
        }
        catch (DecoderFallbackException)
        {
            throw new ProtocolException("A text in a message is not valid UTF-8.");
        }
    }

    /// <summary>A name used only as a key. Latin-1 keeps every byte, whatever encoding the client uses.</summary>
    public string Name() => Encoding.Latin1.GetString(TextBytes());

    private ReadOnlySpan<byte> Take(int count)
    {
        if (count > _rest.Length)
        {
            throw new ProtocolException("A message is shorter than its content.");
        }

        var taken = _rest[..count];
        _rest = _rest[count..];
        return taken;
    }
}
