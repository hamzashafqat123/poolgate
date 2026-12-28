using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using PoolGate.Core;

namespace PoolGate.Proxy;

/// <summary>Listens for PostgreSQL clients, logs them in and hands them to a <see cref="ClientSession"/>.</summary>
public sealed class ProxyServer : IAsyncDisposable
{
    private const int ClientBufferSize = 8 * 1024;
    private const int MaxStartupPacket = 10_000;
    private const int MaxLoginMessage = 4096;

    private readonly ProxyOptions _options;
    private readonly ILogger _log;
    private readonly Dictionary<string, ServerPool> _pools;
    private readonly Dictionary<string, ScramVerifier> _users;
    private readonly byte[] _decoyKey = RandomNumberGenerator.GetBytes(32);
    private readonly ConcurrentDictionary<int, Client> _clients = new();
    private readonly SemaphoreSlim _loginPlaces;
    private readonly CancellationTokenSource _stop = new();
    private readonly CancellationTokenSource _stopAccepting = new();
    private Socket? _listener;
    private Task _accepting = Task.CompletedTask;
    private int _lastClientId;
    private int _connections;
    private int _loggedIn;
    private volatile bool _stopping;

    public ProxyServer(ProxyOptions options, ILogger<ProxyServer> log)
    {
        options.Validate();
        _options = options;
        _log = log;
        _users = options.Users.ToDictionary(u => u.Key, u => ScramVerifier.FromSecret(u.Value));
        _pools = options.Pools.ToDictionary(p => p.Name, p => new ServerPool(p, log));
        _loginPlaces = new SemaphoreSlim(options.MaxPendingLogins);
    }

    public int Port { get; private set; }

    public void Start()
    {
        var address = IPAddress.Parse(_options.ListenAddress);
        _listener = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
        _listener.Bind(new IPEndPoint(address, _options.Port));
        _listener.Listen(512);
        Port = ((IPEndPoint)_listener.LocalEndPoint!).Port;
        _log.LogInformation("PoolGate listens on {Address}:{Port}", _options.ListenAddress, Port);
        _accepting = AcceptAsync();
    }

    /// <summary>
    /// Lets running transactions finish, sends idle clients away, and then closes all server connections.
    /// </summary>
    public async Task StopAsync()
    {
        _stopping = true;
        await _stopAccepting.CancelAsync().ConfigureAwait(false);
        await _accepting.ConfigureAwait(false);
        _listener?.Dispose();
        foreach (var client in _clients.Values)
        {
            client.Session.Drain();
        }

        await WaitForClientsAsync(_options.DrainTimeout).ConfigureAwait(false);
        await _stop.CancelAsync().ConfigureAwait(false);
        await Task.WhenAll(_pools.Values.Select(p => p.CloseAllAsync(TimeSpan.FromSeconds(10)))).ConfigureAwait(false);
        await WaitForClientsAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
    }

    public ProxySnapshot Snapshot() => new(
        [.. _pools.Values.Select(p => p.Snapshot())],
        [.. _clients.Values.Select(c => c.Session.Snapshot()).OrderBy(c => c.Id)],
        Math.Max(0, Volatile.Read(ref _connections) - _clients.Count),
        _stopping);

    public async ValueTask DisposeAsync()
    {
        await _stopAccepting.CancelAsync().ConfigureAwait(false);
        await _stop.CancelAsync().ConfigureAwait(false);
        await _accepting.ConfigureAwait(false);
        _listener?.Dispose();
        foreach (var pool in _pools.Values)
        {
            await pool.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task WaitForClientsAsync(TimeSpan limit)
    {
        var until = Environment.TickCount64 + (long)limit.TotalMilliseconds;
        while (Volatile.Read(ref _connections) > 0 && Environment.TickCount64 < until)
        {
            await Task.Delay(20).ConfigureAwait(false);
        }
    }

    private async Task AcceptAsync()
    {
        while (true)
        {
            try
            {
                // Whoever has not logged in yet takes one of a fixed number of places. Others wait in the queue of
                // the operating system, where they cost the proxy nothing.
                await _loginPlaces.WaitAsync(_stopAccepting.Token).ConfigureAwait(false);
                var socket = await _listener!.AcceptAsync(_stopAccepting.Token).ConfigureAwait(false);
                Interlocked.Increment(ref _connections);
                _ = HandleAsync(socket);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (SocketException e)
            {
                _loginPlaces.Release();
                _log.LogWarning("Could not accept a connection: {Reason}", e.Message);
                await Task.Delay(100).ConfigureAwait(false);
            }
        }
    }

    private async Task HandleAsync(Socket socket)
    {
        await Task.Yield();
        var pending = true;
        void LeavePending()
        {
            if (pending)
            {
                pending = false;
                _loginPlaces.Release();
            }
        }

        var stream = new MessageSocket(socket, ClientBufferSize);
        try
        {
            MessageSocket.Configure(socket);
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
            limit.CancelAfter(_options.LoginTimeout);
            var login = await LogInAsync(stream, limit.Token).ConfigureAwait(false);
            LeavePending();
            if (login is not null)
            {
                await ServeAsync(stream, login).ConfigureAwait(false);
            }
        }
        catch (SqlErrorException e)
        {
            await RefuseAsync(stream, e.Code, e.Message).ConfigureAwait(false);
        }
        catch (Exception e) when (e is ProtocolException or ScramException)
        {
            await RefuseAsync(stream, SqlErrorException.ProtocolViolation, e.Message).ConfigureAwait(false);
        }
        catch (Exception e) when (ServerConnection.IsConnectionLoss(e) || e is OperationCanceledException)
        {
            // Left before the login was complete, or took too long.
        }
        catch (Exception e)
        {
            _log.LogError(e, "A client connection failed");
        }
        finally
        {
            LeavePending();
            stream.Dispose();
            Interlocked.Decrement(ref _connections);
        }
    }

    private async Task ServeAsync(MessageSocket stream, Login login)
    {
        if (Interlocked.Increment(ref _loggedIn) > _options.MaxClients)
        {
            Interlocked.Decrement(ref _loggedIn);
            throw new SqlErrorException(SqlErrorException.TooManyConnections, "PoolGate has too many clients already");
        }

        var id = Interlocked.Increment(ref _lastClientId);
        var secret = RandomNumberGenerator.GetInt32(int.MinValue, int.MaxValue);
        var session = new ClientSession(id, login.User, login.ApplicationName, stream, login.Pool, _options, login.Settings, _log, _stop.Token);
        _clients[id] = new Client(session, secret);
        try
        {
            if (_stopping)
            {
                session.Drain();
            }

            await session.RunAsync(secret).ConfigureAwait(false);
        }
        finally
        {
            _clients.TryRemove(id, out _);
            Interlocked.Decrement(ref _loggedIn);
        }
    }

    /// <summary>Returns null if this was only a cancel request, or if the client left.</summary>
    private async Task<Login?> LogInAsync(MessageSocket stream, CancellationToken cancel)
    {
        for (var refusals = 0; ; refusals++)
        {
            var packet = await ReadStartupPacketAsync(stream, cancel).ConfigureAwait(false);
            if (packet is null)
            {
                return null;
            }

            var version = BinaryPrimitives.ReadInt32BigEndian(packet);
            switch (version)
            {
                case Frontend.SslRequest or Frontend.GssEncryptionRequest when refusals < 2:
                    await stream.WriteAsync("N"u8.ToArray(), cancel).ConfigureAwait(false);
                    continue;
                case Frontend.CancelRequest when packet.Length == 12:
                    await CancelAsync(BinaryPrimitives.ReadInt32BigEndian(packet.AsSpan(4)), packet.AsMemory(8)).ConfigureAwait(false);
                    return null;
            }

            if (version >> 16 != 3)
            {
                throw new SqlErrorException(SqlErrorException.FeatureNotSupported, "PoolGate supports only version 3 of the protocol");
            }

            return await AuthenticateAsync(stream, version, packet, cancel).ConfigureAwait(false);
        }
    }

    private static async Task<byte[]?> ReadStartupPacketAsync(MessageSocket stream, CancellationToken cancel)
    {
        var header = new byte[4];
        if (!await stream.ReadExactlyAsync(header, cancel).ConfigureAwait(false))
        {
            return null;
        }

        var length = BinaryPrimitives.ReadInt32BigEndian(header);
        if (length is < 8 or > MaxStartupPacket)
        {
            throw new ProtocolException("The startup packet has an invalid length.");
        }

        var packet = new byte[length - 4];
        return await stream.ReadExactlyAsync(packet, cancel).ConfigureAwait(false) ? packet : null;
    }

    private async Task<Login> AuthenticateAsync(MessageSocket stream, int version, byte[] packet, CancellationToken cancel)
    {
        var parameters = new Dictionary<string, string>();
        var unknown = new List<string>();
        ReadParameters(packet, parameters, unknown);
        if (!parameters.Remove("user", out var user) || user.Length == 0)
        {
            throw new SqlErrorException("28000", "no PostgreSQL user name specified in startup packet");
        }

        if (!parameters.Remove("database", out var database) || database.Length == 0)
        {
            database = user;
        }

        if (parameters.Remove("replication", out var replication) && replication is not ("false" or "off" or "no" or "0"))
        {
            throw new SqlErrorException(SqlErrorException.FeatureNotSupported, "PoolGate does not support replication connections");
        }

        if (parameters.Remove("options", out var options) && options.Trim().Length > 0)
        {
            throw new SqlErrorException(SqlErrorException.FeatureNotSupported, "PoolGate does not support the startup parameter \"options\"");
        }

        if ((version & 0xFFFF) != 0 || unknown.Count > 0)
        {
            var negotiate = new MessageBuilder().Begin(Backend.NegotiateProtocolVersion).Int32(Frontend.ProtocolVersion3).Int32(unknown.Count);
            unknown.ForEach(name => negotiate.Text(name));
            await stream.WriteAsync(negotiate.ToArray(), cancel).ConfigureAwait(false);
        }

        await CheckPasswordAsync(stream, user, cancel).ConfigureAwait(false);
        if (!_pools.TryGetValue(database, out var pool) || (pool.Options.Users.Count > 0 && !pool.Options.Users.Contains(user)))
        {
            throw new SqlErrorException(SqlErrorException.InvalidDatabase, $"PoolGate has no pool \"{database}\" for this user");
        }

        return new Login(user, parameters.GetValueOrDefault("application_name", ""), pool, new ClientSettings(parameters));
    }

    private static void ReadParameters(byte[] packet, Dictionary<string, string> parameters, List<string> unknown)
    {
        var reader = new BodyReader(packet.AsSpan(4));
        while (true)
        {
            var name = reader.Text();
            if (name.Length == 0)
            {
                return;
            }

            var value = reader.Text();
            if (name.StartsWith("_pq_.", StringComparison.Ordinal))
            {
                unknown.Add(name);
            }
            else
            {
                parameters[name] = value;
            }
        }
    }

    private async Task CheckPasswordAsync(MessageSocket stream, string user, CancellationToken cancel)
    {
        await stream.WriteAsync(
            new MessageBuilder().Begin(Backend.Authentication).Int32(10).Text("SCRAM-SHA-256").Byte(0).ToArray(), cancel).ConfigureAwait(false);
        var known = _users.TryGetValue(user, out var verifier);
        var exchange = new ScramServer(verifier ?? Decoy(user), FirstMessage(await ReadPasswordMessageAsync(stream, cancel).ConfigureAwait(false)));
        await stream.WriteAsync(
            new MessageBuilder().Begin(Backend.Authentication).Int32(11).Bytes(Encoding.UTF8.GetBytes(exchange.FirstMessage)).ToArray(),
            cancel).ConfigureAwait(false);

        var final = exchange.Finish(Encoding.UTF8.GetString(await ReadPasswordMessageAsync(stream, cancel).ConfigureAwait(false)));
        if (final is null || !known)
        {
            throw new SqlErrorException(SqlErrorException.InvalidPassword, $"password authentication failed for user \"{user}\"");
        }

        await stream.WriteAsync(
            new MessageBuilder().Begin(Backend.Authentication).Int32(12).Bytes(Encoding.UTF8.GetBytes(final)).ToArray(), cancel).ConfigureAwait(false);
    }

    private static async Task<byte[]> ReadPasswordMessageAsync(MessageSocket stream, CancellationToken cancel)
    {
        var message = await stream.ReadMessageAsync(MaxLoginMessage, cancel).ConfigureAwait(false)
            ?? throw new IOException("The client left during the login.");
        return message.Type == Frontend.Password
            ? message.Body
            : throw new ProtocolException("Expected a message with a password proof.");
    }

    private static string FirstMessage(byte[] body)
    {
        var reader = new BodyReader(body);
        if (reader.Text() != "SCRAM-SHA-256")
        {
            throw new ProtocolException("The client chose a login method that was not offered.");
        }

        reader.Int32();
        return Encoding.UTF8.GetString(reader.Rest());
    }

    /// <summary>
    /// An unknown user goes through the same steps as a known one with a wrong password, with a salt that stays the
    /// same, so that nobody can find out which names exist.
    /// </summary>
    private ScramVerifier Decoy(string user)
    {
        var bytes = HMACSHA256.HashData(_decoyKey, Encoding.UTF8.GetBytes(user));
        return new ScramVerifier(4096, bytes[..16], new byte[32], new byte[32]);
    }

    private async Task CancelAsync(int clientId, ReadOnlyMemory<byte> secret)
    {
        // PostgreSQL does not say either whether a cancel request was valid.
        if (_clients.TryGetValue(clientId, out var client))
        {
            var expected = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(expected, client.Secret);
            if (CryptographicOperations.FixedTimeEquals(expected, secret.Span))
            {
                await client.Session.CancelAsync().ConfigureAwait(false);
            }
        }
    }

    private static async Task RefuseAsync(MessageSocket stream, string code, string message)
    {
        try
        {
            using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await stream.WriteAsync(new MessageBuilder().Error("FATAL", code, message).ToArray(), limit.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (ServerConnection.IsConnectionLoss(e) || e is OperationCanceledException)
        {
            // Nobody is listening.
        }
    }

    private sealed record Login(string User, string ApplicationName, ServerPool Pool, ClientSettings Settings);

    private sealed record Client(ClientSession Session, int Secret);
}
