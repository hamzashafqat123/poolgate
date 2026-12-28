using System.Buffers;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;
using PoolGate.Core;

namespace PoolGate.Proxy;

/// <summary>
/// One logged-in client. Two loops run side by side: <see cref="ServeAsync"/> takes messages from the client to a
/// server connection, and <see cref="RelayAsync"/> brings the replies back. The first loop attaches a server
/// connection when a request needs one. The second gives it up when the last reply has arrived and no transaction is open.
/// </summary>
internal sealed partial class ClientSession
{
    private const int StagingSize = 16 * 1024;
    private const int MaxOwed = 4096;

    private readonly MessageSocket _client;
    private readonly ServerPool _pool;
    private readonly ProxyOptions _options;
    private readonly ClientSettings _settings;
    private readonly ILogger _log;
    private readonly bool _shareable; // Transaction mode.
    private readonly CancellationTokenSource _stop;
    private readonly CancellationTokenSource _wake;
    private readonly byte[] _staged = new byte[StagingSize];
    private int _stagedCount;
    private bool _partlySent; // Some bytes of a message may have reached the server, but not all.
    private bool _partlyAnswered; // The same towards the client.
    private bool _skipToSync;
    private IReadOnlyDictionary<string, string> _greeting = new Dictionary<string, string>();
    private Task _relay = Task.CompletedTask;

    // Guards everything below, and with it the decision who owns the server connection.
    private readonly object _gate = new();
    private readonly PreparedStatements _statements = new();
    private readonly Dictionary<string, string> _changedSettings = new(StringComparer.OrdinalIgnoreCase);
    private ReplyLedger _ledger = new();
    private ServerConnection? _server;
    private bool _forwarding; // A message is on its way to the server, so the connection must not be given up.
    private TaskCompletionSource<bool>? _delayedRelease; // The transaction is over, but _forwarding was still true.
    private TaskCompletionSource? _ledgerShrunk;
    private CancellationTokenSource? _waitCancel;
    private bool _parked; // Between two messages, waiting for the client.
    private bool _answering; // The last reply has arrived but is not with the client yet.
    private bool _draining;
    private Fault? _fault;

    public ClientSession(
        int id, string user, string applicationName, MessageSocket client, ServerPool pool, ProxyOptions options,
        ClientSettings settings, ILogger log, CancellationToken stop)
    {
        Id = id;
        User = user;
        ApplicationName = applicationName;
        _client = client;
        _pool = pool;
        _options = options;
        _settings = settings;
        _log = log;
        _shareable = pool.Options.Mode == PoolMode.Transaction;
        _stop = CancellationTokenSource.CreateLinkedTokenSource(stop);
        _wake = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
    }

    public int Id { get; }

    public string User { get; }

    public string ApplicationName { get; }

    /// <summary>Serves the client until it leaves, and hands back its server connection.</summary>
    public async Task RunAsync(int secret)
    {
        var polite = false;
        try
        {
            await GreetAsync(secret).ConfigureAwait(false);
            polite = await ServeAsync().ConfigureAwait(false);
        }
        catch (SqlErrorException e)
        {
            Fail(e.Code, e.Message);
        }
        catch (ProtocolException e)
        {
            Fail(SqlErrorException.ProtocolViolation, e.Message);
        }
        catch (Exception e) when (ServerConnection.IsConnectionLoss(e) || e is OperationCanceledException)
        {
            // The client is gone, or the other loop has already said why the session ends.
        }

        await EndAsync(polite).ConfigureAwait(false);
    }

    /// <summary>The user pressed Ctrl+C. Stops only what this client is doing right now.</summary>
    public Task CancelAsync()
    {
        lock (_gate)
        {
            if (_waitCancel is not null)
            {
                _waitCancel.Cancel();
                return Task.CompletedTask;
            }

            // Under the lock: the connection is still ours, and it will not be released before this has arrived.
            return _server is not null && _ledger.Count > 0 ? _server.CancelAsync() : Task.CompletedTask;
        }
    }

    /// <summary>The proxy is stopping. An idle client is sent away now, a busy one after its transaction.</summary>
    public void Drain()
    {
        lock (_gate)
        {
            _draining = true;
            WakeIfIdle();
        }
    }

    public ClientSnapshot Snapshot()
    {
        lock (_gate)
        {
            var state = this switch
            {
                { _waitCancel: not null } => "waiting",
                { _server: null } => "idle",
                { _ledger.Count: > 0 } => "active",
                { _ledger.Status: 'T' } => "in transaction",
                { _ledger.Status: 'E' } => "in failed transaction",
                _ => "idle",
            };
            return new ClientSnapshot(Id, User, _pool.Options.Name, ApplicationName, state, _server?.Id);
        }
    }

    private async Task GreetAsync(int secret)
    {
        _greeting = (await _pool.GreetAsync(_settings, Id, _stop.Token).ConfigureAwait(false)).Parameters;
        var hello = new MessageBuilder().Begin(Backend.Authentication).Int32(0);
        foreach (var (name, value) in _greeting)
        {
            hello.Begin(Backend.ParameterStatus).Text(name).Text(value);
        }

        hello.Begin(Backend.BackendKeyData).Int32(Id).Int32(secret).ReadyForQuery();
        await WriteToClientAsync(hello.ToArray()).ConfigureAwait(false);
    }

    // ---- Client to server ----

    /// <summary>Returns true if the client said goodbye, false if it just disappeared.</summary>
    private async Task<bool> ServeAsync()
    {
        while (true)
        {
            if (!_client.TryPeek(out var type, out var length))
            {
                await EndForwardingAsync().ConfigureAwait(false);
                if (!await WaitForClientAsync().ConfigureAwait(false))
                {
                    return false;
                }

                continue;
            }

            if (length > _options.MaxMessageBytes)
            {
                throw new SqlErrorException(SqlErrorException.ProgramLimitExceeded, "The message is longer than PoolGate allows");
            }

            switch (type)
            {
                case Frontend.Terminate:
                    await EndForwardingAsync().ConfigureAwait(false);
                    return true;
                case Frontend.Parse or Frontend.Bind or Frontend.Describe or Frontend.Execute or Frontend.Close
                    or Frontend.Sync or Frontend.Flush or Frontend.Query or Frontend.FunctionCall
                    or Frontend.CopyData or Frontend.CopyDone or Frontend.CopyFail:
                    break;
                default:
                    throw new ProtocolException($"Unexpected message type {type}.");
            }

            if (ReleaseIsDelayed())
            {
                await EndForwardingAsync().ConfigureAwait(false); // The next message starts on a clean connection.
            }

            if (_skipToSync || !HoldServer())
            {
                await _relay.ConfigureAwait(false); // It may still be writing the last reply.
                if (_skipToSync || !NeedsServer(type))
                {
                    await AnswerAloneAsync(type, length).ConfigureAwait(false);
                    continue;
                }

                try
                {
                    await AttachAsync().ConfigureAwait(false);
                }
                catch (SqlErrorException e)
                {
                    await RefuseAsync(type, length, e).ConfigureAwait(false);
                    continue;
                }
            }

            await ForwardAsync(type, length).ConfigureAwait(false);
        }
    }

    private static bool NeedsServer(byte type) =>
        type is not (Frontend.Sync or Frontend.Flush or Frontend.CopyData or Frontend.CopyDone or Frontend.CopyFail);

    /// <summary>
    /// Messages that need no server: a Sync with nothing before it, and COPY data that arrives after the COPY has
    /// failed, which PostgreSQL would drop as well.
    /// </summary>
    private async Task AnswerAloneAsync(byte type, long length)
    {
        await DropMessageAsync(length).ConfigureAwait(false);
        if (type == Frontend.Sync)
        {
            _skipToSync = false;
            await WriteToClientAsync(new MessageBuilder().ReadyForQuery().ToArray()).ConfigureAwait(false);
        }
    }

    /// <summary>No server connection was available. The client gets an ordinary error and stays connected.</summary>
    private async Task RefuseAsync(byte type, long length, SqlErrorException error)
    {
        var reply = new MessageBuilder().Error("ERROR", error.Code, error.Message);
        if (type is Frontend.Query or Frontend.FunctionCall)
        {
            reply.ReadyForQuery();
        }
        else
        {
            _skipToSync = true; // As PostgreSQL does after an error in a batch.
        }

        await WriteToClientAsync(reply.ToArray()).ConfigureAwait(false);
        await DropMessageAsync(length).ConfigureAwait(false);
    }

    /// <summary>
    /// If the client has a server connection, keeps it from being released until <see cref="EndForwardingAsync"/>.
    /// This has to happen before the first byte is sent. Otherwise the connection could go to another client while
    /// half a message is inside it.
    /// </summary>
    private bool HoldServer()
    {
        lock (_gate)
        {
            return _forwarding = _server is not null;
        }
    }

    private bool ReleaseIsDelayed()
    {
        lock (_gate)
        {
            return _delayedRelease is not null;
        }
    }

    private async Task AttachAsync()
    {
        using var userCancel = new CancellationTokenSource();
        lock (_gate)
        {
            _waitCancel = userCancel;
        }

        ServerConnection? server = null;
        try
        {
            server = await _pool.AcquireAsync(Id, userCancel.Token, _stop.Token).ConfigureAwait(false);
            if (_client.IsClosed())
            {
                _pool.ReturnUnused(server);
                server = null;
                throw new IOException("The client left while it was waiting.");
            }

            try
            {
                await _settings.ApplyAsync(server, _stop.Token).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                if (e is not SqlErrorException)
                {
                    server.Break(e.Message);
                }

                throw ServerConnection.IsConnectionLoss(e)
                    ? new SqlErrorException(SqlErrorException.ConnectionFailure,
                        "PoolGate lost the server connection before the request was sent")
                    : e;
            }

            lock (_gate)
            {
                if (userCancel.IsCancellationRequested)
                {
                    throw new SqlErrorException(SqlErrorException.QueryCanceled, "canceling statement due to user request");
                }

                _statements.MovedToNewServer();
                _ledger = new ReplyLedger(_shareable ? _statements : null);
                _changedSettings.Clear();
                _server = server;
                _forwarding = true;
                server = null;
            }

            _relay = RelayAsync(_server);
        }
        finally
        {
            lock (_gate)
            {
                _waitCancel = null;
            }

            if (server is not null)
            {
                _ = _pool.ReturnAsync(server, 'I');
            }
        }
    }

    private async Task ForwardAsync(byte type, long length)
    {
        _partlySent = true;
        StatementChange? again = null;
        StatementChange? change = null;
        byte[]? parse = null;
        string? used = null; // The prepared statement that this message is about.

        if (_shareable)
        {
            switch (type)
            {
                case Frontend.Parse when length <= _options.MaxStatementBytes:
                    parse = new byte[length];
                    await ReadExactlyAsync(parse).ConfigureAwait(false);
                    used = new BodyReader(parse.AsSpan(5)).Name();
                    break;
                case Frontend.Parse:
                    await BufferAsync(length).ConfigureAwait(false);
                    if (new BodyReader(_client.PeekBody(length)).Name().Length > 0)
                    {
                        throw new SqlErrorException(SqlErrorException.ProgramLimitExceeded,
                            "The prepared statement is longer than PoolGate keeps in transaction mode");
                    }

                    break;
                case Frontend.Bind or Frontend.Describe or Frontend.Close:
                    await BufferAsync(length).ConfigureAwait(false);
                    used = StatementIn(type, _client.PeekBody(length));
                    break;
                case Frontend.Query when length < 256:
                    await BufferAsync(length).ConfigureAwait(false);
                    used = DeallocatedBy(new BodyReader(_client.PeekBody(length)).Name());
                    break;
            }
        }

        bool wanted;
        lock (_gate)
        {
            // An unnamed statement is simply replaced. A second Parse with the same name must fail, so the first
            // statement has to be there.
            if (type is Frontend.Bind or Frontend.Describe || (type == Frontend.Parse && used is { Length: > 0 })
                || (type == Frontend.Query && used is not null))
            {
                again = used is null ? null : _statements.PrepareAgain(used);
            }

            if (again is not null)
            {
                _ledger.Send(Frontend.Parse, again, hidden: true);
            }

            if (_shareable)
            {
                change = type switch
                {
                    Frontend.Parse => parse is null ? _statements.Close("") : _statements.Parse(used!, parse),
                    Frontend.Close or Frontend.Query when used is not null => _statements.Close(used),
                    _ => null,
                };
            }

            wanted = _ledger.Send(type, change);
            if (_shareable && !_ledger.IsCountable)
            {
                throw new SqlErrorException(SqlErrorException.FeatureNotSupported,
                    "COPY FROM STDIN with a Sync before the end of the data needs session pooling");
            }

            if (_statements.StoredBytes > _options.MaxStatementBytesPerClient)
            {
                throw new SqlErrorException(SqlErrorException.ProgramLimitExceeded,
                    "This client has more prepared statements than PoolGate keeps in transaction mode");
            }

            _delayedRelease?.SetResult(false);
            _delayedRelease = null;
        }

        if (again is not null)
        {
            await StageAsync(again.Message!).ConfigureAwait(false);
        }

        if (parse is not null)
        {
            await StageAsync(parse).ConfigureAwait(false);
        }
        else if (wanted)
        {
            await StageMessageAsync(length).ConfigureAwait(false);
        }
        else
        {
            await DropMessageAsync(length).ConfigureAwait(false);
        }

        _partlySent = false;
        await LimitOwedAsync().ConfigureAwait(false);
    }

    /// <summary>A client can send requests faster than they are answered. The list of open requests must not grow forever.</summary>
    private async Task LimitOwedAsync()
    {
        TaskCompletionSource shrunk;
        lock (_gate)
        {
            if (_ledger.Count < MaxOwed)
            {
                return;
            }

            _ledgerShrunk = shrunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        // Without a Flush the server could keep its replies until it gets a Sync.
        await StageAsync(new MessageBuilder().Begin(Frontend.Flush).ToArray()).ConfigureAwait(false);
        await FlushStagedAsync().ConfigureAwait(false);
        await shrunk.Task.WaitAsync(_stop.Token).ConfigureAwait(false);
    }

    private async Task EndForwardingAsync()
    {
        await FlushStagedAsync().ConfigureAwait(false);
        ServerConnection? released = null;
        lock (_gate)
        {
            _forwarding = false;
            if (_delayedRelease is not null)
            {
                // It has to happen here and now. If it were left to the other loop, the next request could come first
                // and find the settings of the last transaction.
                released = _server;
                TryRelease();
                _delayedRelease.SetResult(true);
                _delayedRelease = null;
            }
        }

        if (released is not null)
        {
            _ = _pool.ReturnAsync(released, 'I');
        }
    }

    private async Task<bool> WaitForClientAsync()
    {
        lock (_gate)
        {
            _parked = true;
            WakeIfIdle();
        }

        try
        {
            return await _client.FillAsync(_wake.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!_stop.IsCancellationRequested)
        {
            throw new SqlErrorException(SqlErrorException.AdminShutdown, "PoolGate is shutting down");
        }
        finally
        {
            lock (_gate)
            {
                _parked = false;
            }
        }
    }

    private void NoteAnswered()
    {
        lock (_gate)
        {
            _answering = false;
            WakeIfIdle();
        }
    }

    /// <summary>
    /// Sends an idle client away if the proxy is stopping, but never before it has the last reply: it would not know
    /// whether its COMMIT has worked. Call it with the lock held.
    /// </summary>
    private void WakeIfIdle()
    {
        if (_draining && _parked && !_answering && (_server is null || _ledger.IsSettled))
        {
            _wake.Cancel();
        }
    }

    private async ValueTask FillAsync()
    {
        await FlushStagedAsync().ConfigureAwait(false);
        if (!await _client.FillAsync(_stop.Token).ConfigureAwait(false))
        {
            throw new IOException("The client left in the middle of a message.");
        }
    }

    /// <summary>Waits until the message, or as much of it as fits, is in the buffer.</summary>
    private async ValueTask BufferAsync(long length)
    {
        while (_client.Buffered < Math.Min(length, _client.Buffer.Length))
        {
            await FillAsync().ConfigureAwait(false);
        }
    }

    private async ValueTask ReadExactlyAsync(byte[] target)
    {
        if (_client.Buffered < target.Length)
        {
            await FlushStagedAsync().ConfigureAwait(false);
        }

        if (!await _client.ReadExactlyAsync(target, _stop.Token).ConfigureAwait(false))
        {
            throw new IOException("The client left in the middle of a message.");
        }
    }

    private async ValueTask DropMessageAsync(long length)
    {
        _client.Take(length);
        while (_client.BodyLeft > 0)
        {
            await FillAsync().ConfigureAwait(false);
            _client.TakeBodyPart();
        }
    }

    /// <summary>Passes a message on in pieces. It is never in memory as a whole.</summary>
    private async ValueTask StageMessageAsync(long length)
    {
        var from = _client.Position;
        _client.Take(length);
        await StageAsync(_client.Buffer.AsMemory(from, _client.Position - from)).ConfigureAwait(false);
        while (_client.BodyLeft > 0)
        {
            await FillAsync().ConfigureAwait(false);
            from = _client.Position;
            _client.TakeBodyPart();
            await StageAsync(_client.Buffer.AsMemory(from, _client.Position - from)).ConfigureAwait(false);
        }
    }

    private async ValueTask StageAsync(ReadOnlyMemory<byte> bytes)
    {
        while (!bytes.IsEmpty)
        {
            if (_stagedCount == _staged.Length)
            {
                await FlushStagedAsync().ConfigureAwait(false);
            }

            var part = bytes[..Math.Min(bytes.Length, _staged.Length - _stagedCount)];
            part.CopyTo(_staged.AsMemory(_stagedCount));
            _stagedCount += part.Length;
            bytes = bytes[part.Length..];
        }
    }

    private async ValueTask FlushStagedAsync()
    {
        if (_stagedCount > 0)
        {
            await _server!.Stream.WriteAsync(_staged.AsMemory(0, _stagedCount), _stop.Token).ConfigureAwait(false);
            _stagedCount = 0;
        }
    }

    private static string? StatementIn(byte type, ReadOnlySpan<byte> body)
    {
        var reader = new BodyReader(body);
        if (type == Frontend.Bind)
        {
            reader.TextBytes(); // The portal.
            return reader.Name();
        }

        return reader.Byte() == (byte)'S' ? reader.Name() : null;
    }

    /// <summary>Some drivers drop protocol-level statements with SQL text instead of a Close message.</summary>
    private static string? DeallocatedBy(string sql)
    {
        var match = Deallocate().Match(sql);
        return !match.Success ? null
            : match.Groups["quoted"] is { Success: true } quoted ? quoted.Value.Replace("\"\"", "\"", StringComparison.Ordinal)
            : match.Groups["plain"].Value.ToLowerInvariant();
    }

    [GeneratedRegex("""^\s*DEALLOCATE\s+(PREPARE\s+)?(?!ALL\s*;?\s*$)("(?<quoted>([^"]|"")+)"|(?<plain>[A-Za-z_][\w$]*))\s*;?\s*$""",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex Deallocate();

    // ---- Server to client ----

    /// <summary>
    /// Passes replies to the client and reads on only after the client has taken them. A slow client therefore slows
    /// PostgreSQL down instead of filling the memory of the proxy.
    /// </summary>
    private async Task RelayAsync(ServerConnection server)
    {
        var lastType = (byte)0;
        try
        {
            while (true)
            {
                var stream = server.Stream;
                var from = stream.Position;
                stream.TakeBodyPart();
                while (stream.BodyLeft == 0 && TryPeekReply(stream, out var type, out var length))
                {
                    var start = stream.Position;
                    ReplyAction action;
                    Ending? ending = null;
                    lock (_gate)
                    {
                        action = _ledger.Receive(type, stream.PeekBody(length));
                        if (_ledger.Count < MaxOwed / 2)
                        {
                            _ledgerShrunk?.TrySetResult();
                        }

                        if (!_ledger.IsCountable && _shareable)
                        {
                            throw new ProtocolException("COPY FROM STDIN with a Sync before the end of the data needs session pooling");
                        }

                        if (type == Backend.ReadyForQuery)
                        {
                            _answering = true;
                            ending = _shareable && _ledger.IsSettled ? EndTransaction(server, from, length) : null;
                        }
                    }

                    lastType = type;
                    if (ending is not null)
                    {
                        // From here on the buffer may belong to the next client.
                        if (await FinishTransactionAsync(server, ending).ConfigureAwait(false))
                        {
                            return;
                        }

                        from = stream.Position;
                        continue;
                    }

                    if (type == Backend.ParameterStatus && length <= stream.Buffered)
                    {
                        NoteSetting(server, stream.PeekBody(length));
                    }

                    stream.Take(length);
                    if (action == ReplyAction.Hide)
                    {
                        await WriteToClientAsync(stream.Buffer.AsMemory(from, start - from)).ConfigureAwait(false);
                        from = stream.Position;
                    }
                }

                await WriteToClientAsync(stream.Buffer.AsMemory(from, stream.Position - from), stream.BodyLeft == 0).ConfigureAwait(false);
                NoteAnswered();
                if (!await ReadServerAsync(server).ConfigureAwait(false))
                {
                    server.Break("PostgreSQL closed it");
                    Fail(SqlErrorException.ConnectionFailure,
                        lastType == Backend.Error ? null : "PoolGate lost the connection to PostgreSQL. The last request may or may not have been carried out");
                    return;
                }
            }
        }
        catch (ProtocolException e)
        {
            _log.LogError("Client {Client}: {Reason}", Id, e.Message);
            server.Break(e.Message);
            Fail(SqlErrorException.ProtocolViolation, e.Message);
        }
        catch (Exception e) when (ServerConnection.IsConnectionLoss(e) || e is OperationCanceledException)
        {
            // The client does not take its replies any more. The other loop must not wait for it.
            await _stop.CancelAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Short messages are looked at as a whole. Rows and other long ones are passed on as they come.</summary>
    private static bool TryPeekReply(MessageSocket stream, out byte type, out long length) =>
        stream.TryPeek(out type, out length)
        && (stream.Buffered >= length || length > stream.Buffer.Length
            || type is Backend.DataRow or Backend.CopyData or Backend.RowDescription);

    private async ValueTask<bool> ReadServerAsync(ServerConnection server)
    {
        try
        {
            return await server.Stream.FillAsync(_stop.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (ServerConnection.IsConnectionLoss(e))
        {
            server.Break(e.Message);
            return false;
        }
    }

    /// <summary>
    /// The one place where a client gives up its server connection. Call it with the lock held. The ledger must show
    /// that nothing is owed, and the other loop must not be in the middle of sending something.
    /// </summary>
    private bool TryRelease()
    {
        if (_forwarding || !_ledger.IsSettled)
        {
            return false;
        }

        _server = null;
        return true;
    }

    /// <summary>
    /// The last reply of a transaction is here. Decides in one step, before the client can know that reply, whether
    /// the connection is released now or by the other loop at the end of the message that is still on its way. Also
    /// takes the end of the reply out of the buffer, which the next client will use. Call it with the lock held.
    /// </summary>
    private Ending EndTransaction(ServerConnection server, int from, long readyLength)
    {
        var stream = server.Stream;
        string[] corrected = [.. _changedSettings.Keys.Where(_greeting.ContainsKey)];
        _changedSettings.Clear();

        // In transaction mode a SET ends with the transaction. The driver has been told the new value, so it must also
        // be told that the old one is back.
        var corrections = ParameterStatus(corrected, _greeting);
        var beforeReady = stream.Position - from;
        var length = beforeReady + corrections.Length + (int)readyLength;
        var reply = ArrayPool<byte>.Shared.Rent(length);
        stream.Buffer.AsSpan(from, beforeReady).CopyTo(reply);
        corrections.CopyTo(reply, beforeReady);
        stream.Buffer.AsSpan(stream.Position, (int)readyLength).CopyTo(reply.AsSpan(beforeReady + corrections.Length));
        stream.Take(readyLength);
        if (!TryRelease())
        {
            _delayedRelease = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        return new Ending(reply, length, corrected, _delayedRelease?.Task);
    }

    /// <summary>
    /// Sends the end of the reply. A released connection is handed back before the client has read this, so a client
    /// that stops reading does not hold it. Returns false if the client keeps the connection because it had already
    /// started a new request.
    /// </summary>
    private async Task<bool> FinishTransactionAsync(ServerConnection server, Ending ending)
    {
        if (ending.Delayed is null)
        {
            _ = _pool.ReturnAsync(server, 'I');
        }

        try
        {
            await WriteToClientAsync(ending.Reply.AsMemory(0, ending.Length)).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(ending.Reply);
        }

        NoteAnswered();
        if (ending.Delayed is null || await ending.Delayed.WaitAsync(_stop.Token).ConfigureAwait(false))
        {
            return true;
        }

        // The settings are still in force.
        foreach (var name in ending.Corrected)
        {
            _changedSettings[name] = server.Parameters[name];
        }

        await WriteToClientAsync(ParameterStatus(ending.Corrected, server.Parameters)).ConfigureAwait(false);
        return false;
    }

    private static byte[] ParameterStatus(string[] names, IReadOnlyDictionary<string, string> values)
    {
        var messages = new MessageBuilder();
        foreach (var name in names)
        {
            messages.Begin(Backend.ParameterStatus).Text(name).Text(values[name]);
        }

        return messages.ToArray();
    }

    private void NoteSetting(ServerConnection server, ReadOnlySpan<byte> body)
    {
        server.NoteParameter(body);
        var reader = new BodyReader(body);
        var (name, value) = (reader.Text(), reader.Text());
        if (_greeting.TryGetValue(name, out var usual) && usual == value)
        {
            _changedSettings.Remove(name);
        }
        else
        {
            _changedSettings[name] = value;
        }
    }

    private async ValueTask WriteToClientAsync(ReadOnlyMemory<byte> bytes, bool whole = true)
    {
        if (!bytes.IsEmpty)
        {
            _partlyAnswered = true;
            await _client.WriteAsync(bytes, _stop.Token).ConfigureAwait(false);
            _partlyAnswered = !whole;
        }
    }

    // ---- The end ----

    /// <summary>The first reason wins. No text means that the client already knows it.</summary>
    private void Fail(string code, string? message)
    {
        lock (_gate)
        {
            _fault ??= new Fault(code, message);
        }

        _stop.Cancel();
    }

    private async Task EndAsync(bool polite)
    {
        // First stop the relay loop. Until then it can still release the connection by itself.
        await _stop.CancelAsync().ConfigureAwait(false);
        await _relay.ConfigureAwait(false);
        ServerConnection? server;
        lock (_gate)
        {
            server = _server;
            _server = null;
        }

        await SayGoodbyeAsync().ConfigureAwait(false);
        _client.Dispose();

        if (server is not null)
        {
            if (_partlySent || _stagedCount > 0)
            {
                server.Break("the client left in the middle of a message");
            }
            else if (!_ledger.IsCountable)
            {
                server.Break("the number of open replies is unknown");
            }

            if (polite && !server.Broken)
            {
                // Whoever sends a query and says goodbye wants the query to be carried out.
                server.State = "finishing";
                try
                {
                    await SettleAsync(server, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception e) when (ServerConnection.IsConnectionLoss(e) || e is ProtocolException)
                {
                    server.Break(e.Message);
                }
            }

            await _pool.ReturnAsync(server, _ledger.Status, polite ? null : limit => InterruptAsync(server, limit)).ConfigureAwait(false);
        }

        _wake.Dispose();
        _stop.Dispose();
    }

    private async Task SayGoodbyeAsync()
    {
        if (_fault is not { Message: { } message } || _partlyAnswered)
        {
            return;
        }

        try
        {
            using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await _client.WriteAsync(new MessageBuilder().Error("FATAL", _fault.Code, message).ToArray(), limit.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (ServerConnection.IsConnectionLoss(e) || e is OperationCanceledException)
        {
            // Nobody is listening.
        }
    }

    /// <summary>The client vanished. Stops its statement and waits until the server has answered everything.</summary>
    private async Task<char> InterruptAsync(ServerConnection server, CancellationToken limit)
    {
        var settling = SettleAsync(server, limit);
        while (!settling.IsCompleted)
        {
            // Again and again, because several statements can be waiting in the pipeline.
            _ = server.CancelAsync();
            await Task.WhenAny(settling, Task.Delay(1000, limit)).ConfigureAwait(false);
        }

        await settling.ConfigureAwait(false);
        return _ledger.Status;
    }

    /// <summary>Completes an unfinished batch or COPY and reads all replies that are still owed. Nobody sees them.</summary>
    private async Task SettleAsync(ServerConnection server, CancellationToken cancel)
    {
        var stream = server.Stream;
        while (true)
        {
            stream.TakeBodyPart();
            while (stream.BodyLeft == 0 && TryPeekReply(stream, out var type, out var length))
            {
                _ledger.Receive(type, stream.PeekBody(length));
                stream.Take(length);
            }

            var ending = new MessageBuilder();
            if (_ledger.InCopyIn)
            {
                _ledger.Send(Frontend.CopyFail);
                ending.Begin(Frontend.CopyFail).Text("the client has left");
            }

            if (_ledger.NeedsSync)
            {
                _ledger.Send(Frontend.Sync);
                ending.Begin(Frontend.Sync);
            }

            if (!_ledger.IsCountable)
            {
                throw new ProtocolException("The number of open replies is unknown.");
            }

            await stream.WriteAsync(ending.ToArray(), cancel).ConfigureAwait(false);
            if (_ledger.Count == 0)
            {
                return;
            }

            if (!await stream.FillAsync(cancel).ConfigureAwait(false))
            {
                throw new IOException("PostgreSQL closed the connection.");
            }
        }
    }

    /// <param name="Reply">The rest of the reply, from a pool of buffers.</param>
    /// <param name="Length">How much of that buffer is used.</param>
    /// <param name="Corrected">Settings that the client was told are back to normal.</param>
    /// <param name="Delayed">Null if the connection was released. Else becomes true when the other loop does it.</param>
    private sealed record Ending(byte[] Reply, int Length, string[] Corrected, Task<bool>? Delayed);

    private sealed record Fault(string Code, string? Message);
}
