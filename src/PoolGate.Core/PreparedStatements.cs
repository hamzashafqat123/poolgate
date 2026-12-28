namespace PoolGate.Core;

/// <summary>
/// The prepared statements of one client in transaction mode. PostgreSQL ties a statement to a connection, but here a
/// client gets a different, freshly cleaned connection for every transaction. So the proxy keeps the client's Parse
/// messages and sends one again, unseen by the client, when a statement is used on a connection that lacks it.
/// </summary>
/// <remarks>
/// A change takes effect only when the server confirms it, because a failed batch undoes it. Until then it is pending,
/// and later messages of the same pipeline already see it.
/// </remarks>
public sealed class PreparedStatements
{
    private readonly Dictionary<string, Confirmed> _confirmed = [];
    private readonly Dictionary<string, StatementChange> _pending = [];
    private int _attachment;

    /// <summary>Bytes of SQL text kept for this client.</summary>
    public long StoredBytes { get; private set; }

    /// <summary>The client now talks to another server connection, which has none of its statements.</summary>
    public void MovedToNewServer()
    {
        _attachment++;
        foreach (var change in _pending.Values.ToArray())
        {
            Discard(change);
        }
    }

    /// <summary>The client sent this Parse message.</summary>
    public StatementChange Parse(string name, byte[] message) => Add(new StatementChange(name, message));

    /// <summary>The client sent Close, or DEALLOCATE as SQL text.</summary>
    public StatementChange Close(string name) => Add(new StatementChange(name, null));

    /// <summary>
    /// The client is about to use this name. If the statement exists but not on this server connection, returns the
    /// Parse message that has to go first.
    /// </summary>
    public StatementChange? PrepareAgain(string name)
    {
        if (_pending.ContainsKey(name) || !_confirmed.TryGetValue(name, out var known) || known.Attachment == _attachment)
        {
            return null;
        }

        return Add(new StatementChange(name, known.Message));
    }

    public void Confirm(StatementChange? change)
    {
        if (change is null)
        {
            return;
        }

        // Swap the bytes of the pending copy for those of the confirmed one.
        Forget(change.Name);
        if (change.Message is not null)
        {
            _confirmed[change.Name] = new Confirmed(change.Message, _attachment);
            StoredBytes += change.Message.Length;
        }

        Discard(change);
    }

    /// <summary>The server skipped or refused the message.</summary>
    public void Discard(StatementChange? change)
    {
        if (change is { Open: true })
        {
            change.Open = false;
            StoredBytes -= change.Message?.Length ?? 0;
            if (_pending.TryGetValue(change.Name, out var latest) && ReferenceEquals(latest, change))
            {
                _pending.Remove(change.Name);
            }
        }
    }

    /// <summary>DISCARD ALL or DEALLOCATE ALL ran. Statements sent after it are pending and stay.</summary>
    public void Clear()
    {
        foreach (var name in _confirmed.Keys.ToArray())
        {
            Forget(name);
        }
    }

    private StatementChange Add(StatementChange change)
    {
        StoredBytes += change.Message?.Length ?? 0;
        _pending[change.Name] = change;
        return change;
    }

    private void Forget(string name)
    {
        if (_confirmed.Remove(name, out var old))
        {
            StoredBytes -= old.Message.Length;
        }
    }

    private readonly record struct Confirmed(byte[] Message, int Attachment);
}

/// <summary>A statement that will exist (or, without a message, stop existing) once the server confirms it.</summary>
public sealed class StatementChange(string name, byte[]? message)
{
    public string Name { get; } = name;

    public byte[]? Message { get; } = message;

    internal bool Open { get; set; } = true;
}
