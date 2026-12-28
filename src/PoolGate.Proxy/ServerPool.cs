using Microsoft.Extensions.Logging;
using PoolGate.Core;

namespace PoolGate.Proxy;

/// <summary>
/// The server connections of one pool and the queue of clients that wait for one. Never more than
/// <see cref="PoolOptions.Size"/> connections exist, and a connection that is being opened, cleaned or closed counts.
/// </summary>
internal sealed class ServerPool : IAsyncDisposable
{
    private static readonly TimeSpan _maxBackoff = TimeSpan.FromSeconds(1);

    private readonly object _lock = new();
    private readonly LinkedList<Waiter> _waiting = new();
    private readonly List<ServerConnection> _idle = []; // The last one was used most recently.
    private readonly HashSet<ServerConnection> _all = [];
    private readonly Dictionary<string, Greeting> _greetings = [];
    private readonly CancellationTokenSource _closed = new();
    private readonly TaskCompletionSource _empty = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Timer _sweeper;
    private readonly ILogger _log;

    private int _places; // Taken places: open connections, and those being opened or closed.
    private int _opening;
    private TimeSpan _backoff = TimeSpan.Zero;
    private bool _retryPlanned;
    private bool _stopping;
    private string? _lastOpenError;
    private long _transactions;
    private long _replaced;

    public ServerPool(PoolOptions options, ILogger log)
    {
        Options = options;
        _log = log;
        _sweeper = new Timer(_ => Sweep(), null, 1000, 1000);
    }

    public PoolOptions Options { get; }

    /// <summary>Waits for a connection, first come first served.</summary>
    public async Task<ServerConnection> AcquireAsync(int clientId, CancellationToken userCancel, CancellationToken stop)
    {
        Waiter waiter;
        List<ServerConnection> dead = [];
        try
        {
            lock (_lock)
            {
                if (_stopping)
                {
                    throw new SqlErrorException(SqlErrorException.AdminShutdown, "PoolGate is shutting down");
                }

                while (_waiting.Count == 0 && _idle.Count > 0)
                {
                    var server = _idle[^1];
                    _idle.RemoveAt(_idle.Count - 1);
                    if (!server.Stream.HasNews())
                    {
                        Hand(server, clientId);
                        return server;
                    }

                    // An idle connection has nothing to say, except that PostgreSQL is closing it.
                    dead.Add(server);
                }

                waiter = new Waiter(clientId);
                waiter.Node = _waiting.AddLast(waiter);
                OpenIfNeeded();
            }
        }
        finally
        {
            foreach (var server in dead)
            {
                _ = CloseAsync(server, "PostgreSQL closed it while it was idle");
            }
        }

        using var limit = CancellationTokenSource.CreateLinkedTokenSource(userCancel, stop);
        limit.CancelAfter(Options.WaitTimeout);
        await using var registration = limit.Token.Register(() => GiveUp(waiter)).ConfigureAwait(false);
        return await waiter.Result.Task.ConfigureAwait(false) ?? throw WhyNot(userCancel, stop);
    }

    /// <summary>
    /// Takes a connection back and cleans it before anybody else can have it. If <paramref name="settle"/> is given,
    /// the last client left in the middle of something, and it brings the connection to a point where it can be cleaned.
    /// </summary>
    public async Task ReturnAsync(ServerConnection server, char status, Func<CancellationToken, Task<char>>? settle = null)
    {
        Interlocked.Increment(ref _transactions);
        server.HeldBy = null;
        server.State = "cleaning";
        var clean = false;
        try
        {
            if (!server.Broken)
            {
                using var limit = new CancellationTokenSource(Options.CleanupTimeout);
                if (settle is not null)
                {
                    status = await settle(limit.Token).ConfigureAwait(false);
                }

                clean = await server.CancelsArrivedAsync().ConfigureAwait(false);
                if (clean)
                {
                    await server.CleanAsync(status, limit.Token).ConfigureAwait(false);
                }
            }
        }
        catch (Exception e) when (IsServerFault(e))
        {
            clean = false;
            server.Break("it could not be cleaned: " + e.Message);
        }

        if (clean && Environment.TickCount64 < server.ExpiresAt)
        {
            Offer(server);
        }
        else
        {
            await CloseAsync(server, clean ? "it is too old" : "a cancel request may still arrive").ConfigureAwait(false);
        }
    }

    /// <summary>Gives back a connection that the client never used.</summary>
    public void ReturnUnused(ServerConnection server) => Offer(server);

    /// <summary>
    /// What a client with these startup settings has to be told at login. PostgreSQL itself applies and reports them
    /// once; later clients with the same settings get the same answer.
    /// </summary>
    public async Task<Greeting> GreetAsync(ClientSettings settings, int clientId, CancellationToken stop)
    {
        lock (_lock)
        {
            if (_greetings.TryGetValue(settings.Key, out var known))
            {
                return known;
            }
        }

        var server = await AcquireAsync(clientId, CancellationToken.None, stop).ConfigureAwait(false);
        try
        {
            await settings.ApplyAsync(server, stop).ConfigureAwait(false);
            var greeting = new Greeting(new Dictionary<string, string>(server.Parameters, StringComparer.OrdinalIgnoreCase));
            lock (_lock)
            {
                if (_greetings.Count < 200)
                {
                    _greetings[settings.Key] = greeting;
                }
            }

            _ = ReturnAsync(server, 'I');
            return greeting;
        }
        catch (Exception e)
        {
            if (e is not SqlErrorException)
            {
                server.Break(e.Message);
            }

            _ = ReturnAsync(server, 'I');
            if (ServerConnection.IsConnectionLoss(e))
            {
                throw new SqlErrorException(SqlErrorException.ConnectionFailure, "PoolGate lost the server connection");
            }

            throw;
        }
    }

    /// <summary>Closes all connections. Clients must be gone.</summary>
    public async Task CloseAllAsync(TimeSpan limit)
    {
        List<ServerConnection> idle;
        lock (_lock)
        {
            _stopping = true;
            idle = [.. _idle];
            _idle.Clear();
            while (_waiting.First is { } first)
            {
                Remove(first.Value, null);
            }

            if (_places == 0)
            {
                _empty.TrySetResult();
            }
        }

        foreach (var server in idle)
        {
            _ = CloseAsync(server, "PoolGate is shutting down");
        }

        await Task.WhenAny(_empty.Task, Task.Delay(limit)).ConfigureAwait(false);
        await _closed.CancelAsync().ConfigureAwait(false);
    }

    public PoolSnapshot Snapshot()
    {
        lock (_lock)
        {
            return new PoolSnapshot(
                Options.Name, Options.Mode, Options.Size, _places, _opening, _waiting.Count,
                Interlocked.Read(ref _transactions), Interlocked.Read(ref _replaced), _lastOpenError,
                [.. _all.OrderBy(s => s.Id).Select(s => new ServerSnapshot(s.Id, s.BackendPid, s.State, s.HeldBy))]);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _sweeper.DisposeAsync().ConfigureAwait(false);
        await _closed.CancelAsync().ConfigureAwait(false);
        ServerConnection[] left;
        lock (_lock)
        {
            _stopping = true;
            left = [.. _all];
        }

        foreach (var server in left)
        {
            server.Dispose();
        }
    }

    private static bool IsServerFault(Exception e) =>
        ServerConnection.IsConnectionLoss(e)
        || e is SqlErrorException or ProtocolException or ScramException or OperationCanceledException;

    private static void Hand(ServerConnection server, int clientId)
    {
        server.HeldBy = clientId;
        server.State = "in use";
    }

    /// <summary>A clean connection goes to the client that has waited longest.</summary>
    private void Offer(ServerConnection server)
    {
        lock (_lock)
        {
            if (!_stopping)
            {
                if (_waiting.First is { } first)
                {
                    Hand(server, first.Value.ClientId);
                    Remove(first.Value, server);
                    return;
                }

                server.HeldBy = null;
                server.State = "idle";
                server.IdleSince = Environment.TickCount64;
                _idle.Add(server);
                return;
            }
        }

        _ = CloseAsync(server, "PoolGate is shutting down");
    }

    private void Remove(Waiter waiter, ServerConnection? result)
    {
        if (waiter.Node is { } node)
        {
            waiter.Node = null;
            _waiting.Remove(node);
            waiter.Result.SetResult(result);
        }
    }

    private void GiveUp(Waiter waiter)
    {
        lock (_lock)
        {
            // Does nothing if a connection was handed over a moment ago. The waiter then has it and uses it.
            Remove(waiter, null);
        }
    }

    private Exception WhyNot(CancellationToken userCancel, CancellationToken stop)
    {
        if (userCancel.IsCancellationRequested)
        {
            return new SqlErrorException(SqlErrorException.QueryCanceled, "canceling statement due to user request");
        }

        if (stop.IsCancellationRequested)
        {
            return new OperationCanceledException(stop);
        }

        lock (_lock)
        {
            if (_stopping)
            {
                return new SqlErrorException(SqlErrorException.AdminShutdown, "PoolGate is shutting down");
            }

            var seconds = Options.WaitTimeout.TotalSeconds;
            return _lastOpenError is { } reason
                ? new SqlErrorException(SqlErrorException.CannotConnectNow,
                    $"PoolGate could not connect to PostgreSQL within {seconds:0.###} s: {reason}")
                : new SqlErrorException(SqlErrorException.TooManyConnections,
                    $"PoolGate: no server connection became free within {seconds:0.###} s (pool size {Options.Size})");
        }
    }

    /// <summary>Call it with the lock held.</summary>
    private void OpenIfNeeded()
    {
        while (!_stopping && !_retryPlanned && _waiting.Count > _opening && _places < Options.Size)
        {
            _places++;
            _opening++;
            _ = OpenAsync();
        }
    }

    private async Task OpenAsync()
    {
        await Task.Yield(); // The caller holds the lock.
        try
        {
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(_closed.Token);
            limit.CancelAfter(Options.ConnectTimeout);
            var server = await ServerConnection.OpenAsync(Options, limit.Token).ConfigureAwait(false);
            lock (_lock)
            {
                _opening--;
                _backoff = TimeSpan.Zero;
                _lastOpenError = null;
                if (_all.Count == 0)
                {
                    _greetings.Clear(); // PostgreSQL may have been restarted with other settings.
                }

                _all.Add(server);
            }

            Offer(server);
        }
        catch (Exception e) when (IsServerFault(e))
        {
            var reason = e is OperationCanceledException ? "the connection attempt timed out" : e.Message;
            _log.LogWarning("Pool {Pool}: cannot connect to PostgreSQL: {Reason}", Options.Name, reason);
            lock (_lock)
            {
                _opening--;
                _lastOpenError = reason;
                PlanRetry();
                FreePlace();
            }
        }
    }

    /// <summary>
    /// Clients stay in the queue while PostgreSQL restarts, and give up only when their own time is over. Waits a
    /// little longer after each failure.
    /// </summary>
    private void PlanRetry()
    {
        _backoff = TimeSpan.FromMilliseconds(Math.Clamp(_backoff.TotalMilliseconds * 2, 50, _maxBackoff.TotalMilliseconds));
        if (!_retryPlanned)
        {
            _retryPlanned = true;
            _ = RetryAsync(_backoff);
        }

        async Task RetryAsync(TimeSpan delay)
        {
            await Task.Delay(delay).ConfigureAwait(false);
            lock (_lock)
            {
                _retryPlanned = false;
                OpenIfNeeded();
            }
        }
    }

    private async Task CloseAsync(ServerConnection server, string reason)
    {
        _log.LogInformation("Pool {Pool}: connection {Server} is closed: {Reason}", Options.Name, server.Id, server.Fault ?? reason);
        server.State = "closing";
        await server.CloseAsync(_closed.Token).ConfigureAwait(false);
        Interlocked.Increment(ref _replaced);
        lock (_lock)
        {
            _all.Remove(server);
            FreePlace();
        }
    }

    private void FreePlace()
    {
        _places--;
        OpenIfNeeded();
        if (_stopping && _places == 0)
        {
            _empty.TrySetResult();
        }
    }

    /// <summary>Closes idle connections that are too old, have been idle too long, or were closed by PostgreSQL.</summary>
    private void Sweep()
    {
        List<ServerConnection> ended;
        lock (_lock)
        {
            var now = Environment.TickCount64;
            ended = _idle.FindAll(s => now >= s.ExpiresAt
                || now - s.IdleSince >= Options.ServerIdleTimeout.TotalMilliseconds
                || s.Stream.HasNews());
            _idle.RemoveAll(ended.Contains);
        }

        foreach (var server in ended)
        {
            _ = CloseAsync(server, "it was idle for too long, is too old, or PostgreSQL closed it");
        }
    }

    private sealed class Waiter(int clientId)
    {
        public int ClientId { get; } = clientId;

        public LinkedListNode<Waiter>? Node { get; set; }

        public TaskCompletionSource<ServerConnection?> Result { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}

/// <summary>The settings that PostgreSQL reports to a client at login.</summary>
internal sealed record Greeting(IReadOnlyDictionary<string, string> Parameters);
