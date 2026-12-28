using System.Net.Sockets;
using System.Text;
using PoolGate.Core;

namespace PoolGate.Proxy;

/// <summary>One logged-in connection to PostgreSQL.</summary>
internal sealed class ServerConnection : IDisposable
{
    private const int BufferSize = 16 * 1024;
    private const int MaxControlMessage = 1024 * 1024;

    private static int _lastId;

    private readonly PoolOptions _options;
    private Task<bool> _cancels = Task.FromResult(true);
    private int _secret;

    private ServerConnection(PoolOptions options, MessageSocket stream)
    {
        _options = options;
        Stream = stream;
        ExpiresAt = Environment.TickCount64
            + (long)(options.ServerLifetime.TotalMilliseconds * (0.9 + (0.1 * Random.Shared.NextDouble())));
    }

    public int Id { get; } = Interlocked.Increment(ref _lastId);

    public MessageSocket Stream { get; }

    public int BackendPid { get; private set; }

    /// <summary>Lifetimes vary by a tenth, so that connections opened together do not all end together.</summary>
    public long ExpiresAt { get; }

    public long IdleSince { get; set; }

    /// <summary>For display only.</summary>
    public string State { get; set; } = "idle";

    /// <summary>For display only.</summary>
    public int? HeldBy { get; set; }

    /// <summary>Settings that PostgreSQL reports, with their current values.</summary>
    public Dictionary<string, string> Parameters { get; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>The same settings right after the login, which is what DISCARD ALL returns to.</summary>
    public Dictionary<string, string> Defaults { get; private set; } = [];

    /// <summary>A message was only partly sent or read. No further message can follow it.</summary>
    public bool Broken => Fault is not null;

    /// <summary>Why the connection is broken, for the log.</summary>
    public string? Fault { get; private set; }

    /// <summary>The first reason wins.</summary>
    public void Break(string reason) => Fault ??= reason;

    public static async Task<ServerConnection> OpenAsync(PoolOptions options, CancellationToken cancel)
    {
        var socket = await ConnectAsync(options, cancel).ConfigureAwait(false);
        var server = new ServerConnection(options, new MessageSocket(socket, BufferSize));
        try
        {
            await server.LogInAsync(cancel).ConfigureAwait(false);
            return server;
        }
        catch
        {
            server.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Runs a command of the proxy itself and waits for its end. The reply has to be exactly the reply to this
    /// command; anything else means that an old answer was left over, and throws.
    /// </summary>
    public async Task RunAsync(string sql, string expectedTag, CancellationToken cancel)
    {
        await Stream.WriteAsync(new MessageBuilder().Begin(Frontend.Query).Text(sql).ToArray(), cancel).ConfigureAwait(false);
        var ledger = new ReplyLedger();
        ledger.Send(Frontend.Query);
        SqlErrorException? error = null;
        string? tag = null;
        while (true)
        {
            var (type, body) = await ReadAsync(cancel).ConfigureAwait(false);
            ledger.Receive(type, body);
            switch (type)
            {
                case Backend.ParameterStatus:
                    NoteParameter(body);
                    break;
                case Backend.Error:
                    error ??= ParseError(body);
                    break;
                case Backend.CommandComplete:
                    tag = new BodyReader(body).Text();
                    break;
                case Backend.ReadyForQuery when error is not null:
                    throw error;
                case Backend.ReadyForQuery when tag != expectedTag || ledger.Status != 'I':
                    throw new ProtocolException($"Expected '{expectedTag}' from PostgreSQL but got '{tag}'.");
                case Backend.ReadyForQuery:
                    return;
            }
        }
    }

    /// <summary>
    /// Brings the session back to the state of a new one: no transaction, settings, temporary tables, prepared
    /// statements, cursors, advisory locks or LISTEN.
    /// </summary>
    public async Task CleanAsync(char status, CancellationToken cancel)
    {
        if (status != 'I')
        {
            await RunCleanupAsync("ROLLBACK", cancel).ConfigureAwait(false);
        }

        await RunCleanupAsync("DISCARD ALL", cancel).ConfigureAwait(false);
    }

    /// <summary>
    /// Asks PostgreSQL to stop the running statement. PostgreSQL closes the connection that carried the request after
    /// it has sent the signal, so the end of that connection means that the signal cannot come later.
    /// </summary>
    /// <remarks>Call it only while holding the lock that also guards the release of this connection.</remarks>
    public Task CancelAsync()
    {
        var cancel = SendCancelAsync();
        _cancels = Both(_cancels, cancel);
        return cancel;

        static async Task<bool> Both(Task<bool> earlier, Task<bool> latest) =>
            await earlier.ConfigureAwait(false) & await latest.ConfigureAwait(false);
    }

    /// <summary>Waits until no cancel request is on its way. Returns false if one may still arrive.</summary>
    public Task<bool> CancelsArrivedAsync() => _cancels;

    public void NoteParameter(ReadOnlySpan<byte> body)
    {
        var reader = new BodyReader(body);
        Parameters[reader.Text()] = reader.Text();
    }

    /// <summary>
    /// Ends the connection and waits until PostgreSQL has ended it too. A backend that is still busy does not notice
    /// that its client is gone and still counts as a connection, so its place in the pool must stay taken.
    /// </summary>
    public async Task CloseAsync(CancellationToken giveUp)
    {
        try
        {
            if (!Broken)
            {
                await Stream.WriteAsync(new MessageBuilder().Begin(Frontend.Terminate).ToArray(), giveUp).ConfigureAwait(false);
            }

            Stream.Socket.Shutdown(SocketShutdown.Send);
            var end = WaitForEndAsync(giveUp);
            while (await Task.WhenAny(end, Task.Delay(1000, giveUp)).ConfigureAwait(false) != end && !giveUp.IsCancellationRequested)
            {
                await SendCancelAsync().ConfigureAwait(false);
            }

            await end.ConfigureAwait(false);
        }
        catch (Exception e) when (IsConnectionLoss(e) || e is OperationCanceledException)
        {
            // Gone, which is all that was wanted.
        }
        finally
        {
            Dispose();
        }
    }

    public void Dispose() => Stream.Dispose();

    public static bool IsConnectionLoss(Exception e) => e is SocketException or IOException or ObjectDisposedException;

    private static async Task<Socket> ConnectAsync(PoolOptions options, CancellationToken cancel)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        try
        {
            await socket.ConnectAsync(options.Host, options.Port, cancel).ConfigureAwait(false);
            return MessageSocket.Configure(socket);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    private async Task WaitForEndAsync(CancellationToken cancel)
    {
        var scratch = Stream.Buffer;
        while (await Stream.Socket.ReceiveAsync(scratch, SocketFlags.None, cancel).ConfigureAwait(false) > 0)
        {
        }
    }

    private async Task RunCleanupAsync(string sql, CancellationToken cancel)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await RunAsync(sql, sql, cancel).ConfigureAwait(false);
                return;
            }
            catch (SqlErrorException e) when (e.Code == SqlErrorException.QueryCanceled && attempt < 3)
            {
                // A cancel request that was meant for the last client. Better here than in the next one.
            }
        }
    }

    private async Task<bool> SendCancelAsync()
    {
        try
        {
            using var limit = new CancellationTokenSource(_options.CleanupTimeout);
            using var socket = await ConnectAsync(_options, limit.Token).ConfigureAwait(false);
            var request = new MessageBuilder().Begin(0).Int32(Frontend.CancelRequest).Int32(BackendPid).Int32(_secret);
            await socket.SendAsync(request.ToArray(), SocketFlags.None, limit.Token).ConfigureAwait(false);
            try
            {
                return await socket.ReceiveAsync(new byte[1], SocketFlags.None, limit.Token).ConfigureAwait(false) == 0;
            }
            catch (SocketException e) when (e.SocketErrorCode == SocketError.ConnectionReset)
            {
                return true; // On Windows the PostgreSQL process that handles the request ends without closing the socket.
            }
        }
        catch (Exception e) when (IsConnectionLoss(e) || e is OperationCanceledException)
        {
            return false;
        }
    }

    private async Task<(byte Type, byte[] Body)> ReadAsync(CancellationToken cancel) =>
        await Stream.ReadMessageAsync(MaxControlMessage, cancel).ConfigureAwait(false)
        ?? throw new IOException("PostgreSQL closed the connection.");

    private async Task LogInAsync(CancellationToken cancel)
    {
        var startup = new MessageBuilder().Begin(0).Int32(Frontend.ProtocolVersion3)
            .Text("user").Text(_options.User)
            .Text("database").Text(_options.Database.Length > 0 ? _options.Database : _options.Name)
            .Text("application_name").Text("poolgate")
            .Text("client_encoding").Text("UTF8")
            .Byte(0);
        await Stream.WriteAsync(startup.ToArray(), cancel).ConfigureAwait(false);

        ScramClient? scram = null;
        var serverProved = false;
        while (true)
        {
            var (type, body) = await ReadAsync(cancel).ConfigureAwait(false);
            switch (type)
            {
                case Backend.Authentication:
                    var kind = new BodyReader(body).Int32();
                    if (kind == 0 && (scram is null || serverProved))
                    {
                        break;
                    }

                    var reply = AnswerAuthentication(kind, body.AsSpan(4), ref scram, ref serverProved);
                    if (reply is not null)
                    {
                        await Stream.WriteAsync(reply, cancel).ConfigureAwait(false);
                    }

                    break;
                case Backend.ParameterStatus:
                    NoteParameter(body);
                    break;
                case Backend.BackendKeyData:
                    (BackendPid, _secret) = ReadKey(body);
                    break;
                case Backend.Error:
                    throw ParseError(body);
                case Backend.ReadyForQuery:
                    Defaults = new Dictionary<string, string>(Parameters, StringComparer.OrdinalIgnoreCase);
                    return;
            }
        }
    }

    private byte[]? AnswerAuthentication(int kind, ReadOnlySpan<byte> data, ref ScramClient? scram, ref bool serverProved)
    {
        switch (kind)
        {
            case 10 when scram is null:
                var reader = new BodyReader(data);
                var offered = new List<string>();
                while (!reader.AtEnd)
                {
                    offered.Add(reader.Text());
                }

                if (!offered.Contains("SCRAM-SHA-256"))
                {
                    throw new ScramException("PostgreSQL does not offer SCRAM-SHA-256.");
                }

                scram = new ScramClient(_options.Password);
                var first = Encoding.UTF8.GetBytes(scram.FirstMessage);
                return new MessageBuilder().Begin(Frontend.Password).Text("SCRAM-SHA-256").Int32(first.Length).Bytes(first).ToArray();
            case 11 when scram is not null:
                return new MessageBuilder().Begin(Frontend.Password)
                    .Bytes(Encoding.UTF8.GetBytes(scram.Answer(Encoding.UTF8.GetString(data)))).ToArray();
            case 12 when scram is not null:
                scram.CheckServer(Encoding.UTF8.GetString(data));
                serverProved = true;
                return null;
            default:
                throw new ScramException("PostgreSQL asked for a kind of login that PoolGate does not support. Use scram-sha-256.");
        }
    }

    private static (int Pid, int Secret) ReadKey(byte[] body)
    {
        var reader = new BodyReader(body);
        return (reader.Int32(), reader.Int32());
    }

    private static SqlErrorException ParseError(byte[] body)
    {
        var reader = new BodyReader(body);
        string code = "", message = "";
        for (var field = reader.Byte(); field != 0; field = reader.Byte())
        {
            // Bytes that are not UTF-8 can occur here: before the login, messages use the encoding of the server.
            var text = Encoding.UTF8.GetString(reader.TextBytes());
            code = field == 'C' ? text : code;
            message = field == 'M' ? text : message;
        }

        return new SqlErrorException(code, message);
    }
}
