namespace PoolGate.Core;

public enum ReplyAction
{
    /// <summary>The client asked for this reply.</summary>
    Forward,

    /// <summary>The proxy asked for this reply, not the client.</summary>
    Hide,
}

/// <summary>
/// Keeps account of what one PostgreSQL connection still owes: every message that was sent and not yet answered, in
/// order. PostgreSQL answers strictly in order, so this shows whose turn it is, and when nothing is left. A server
/// connection may only go to another client when <see cref="IsSettled"/> is true.
/// </summary>
/// <remarks>
/// Not thread safe; the owner holds a lock. A message must be recorded before its first byte is sent, so that a reply
/// can never overtake its entry.
/// </remarks>
public sealed class ReplyLedger(PreparedStatements? statements = null)
{
    private readonly Deque<Entry> _owed = new();

    // Extended-protocol messages were sent and no Sync after them. The server is waiting for more.
    private bool _batchOpen;

    // The server reported an error in a batch and now ignores everything up to the next Sync.
    private bool _skipping;

    /// <summary>The transaction status from the last ReadyForQuery: I (idle), T (open) or E (failed).</summary>
    public char Status { get; private set; } = 'I';

    /// <summary>The server is reading COPY data and will not answer until the data ends.</summary>
    public bool InCopyIn { get; private set; }

    /// <summary>
    /// False after a Sync during COPY FROM STDIN. Whether PostgreSQL answers that Sync depends on whether the COPY
    /// had already failed when it was read, and nobody outside the server can know that.
    /// </summary>
    public bool IsCountable { get; private set; } = true;

    public int Count => _owed.Count;

    /// <summary>Every request has been answered, no batch is half sent, and no transaction is open.</summary>
    public bool IsSettled => IsCountable && _owed.Count == 0 && !NeedsSync && !InCopyIn && Status == 'I';

    /// <summary>Only a Sync brings the server back to a point where it answers with ReadyForQuery.</summary>
    public bool NeedsSync => _batchOpen || _skipping;

    /// <summary>
    /// Records a message from the client. Returns false if the server would ignore it anyway and it needs no
    /// forwarding, for example COPY data that was still on its way when the COPY failed.
    /// </summary>
    public bool Send(byte type, StatementChange? change = null, bool hidden = false)
    {
        switch (type)
        {
            case Frontend.CopyData or Frontend.CopyDone or Frontend.CopyFail:
                if (InCopyIn)
                {
                    InCopyIn = type == Frontend.CopyData;
                    return true;
                }

                if (_owed.Count == 0)
                {
                    return false;
                }

                // Sent before the server asked for it. It counts only if a COPY is about to start. One entry is
                // enough for a run of rows.
                if (!_skipping && !(type == Frontend.CopyData && _owed.Last.Type == Frontend.CopyData))
                {
                    _owed.AddLast(new Entry(type, null, false));
                }

                return true;

            case Frontend.Flush:
                return _owed.Count > 0 || NeedsSync;

            case Frontend.Sync:
                if (InCopyIn)
                {
                    IsCountable = false;
                    return true;
                }

                _batchOpen = false;
                _skipping = false;
                break;

            case Frontend.Query or Frontend.FunctionCall:
                if (_skipping)
                {
                    statements?.Discard(change);
                    return true;
                }

                _batchOpen = false;
                break;

            default:
                if (_skipping)
                {
                    statements?.Discard(change);
                    return true;
                }

                _batchOpen = true;
                break;
        }

        _owed.AddLast(new Entry(type, change, hidden));
        return true;
    }

    /// <summary>
    /// Records a message from the server. Throws if it does not answer the oldest open request: then the two sides
    /// disagree, and nothing on this connection can be trusted any more.
    /// </summary>
    public ReplyAction Receive(byte type, ReadOnlySpan<byte> body)
    {
        if (type is Backend.ParameterStatus or Backend.Notice or Backend.Notification || !IsCountable)
        {
            return ReplyAction.Forward;
        }

        SkipLateCopyMessages();
        if (type == Backend.Error)
        {
            HandleError();
            return ReplyAction.Forward;
        }

        if (_owed.Count == 0)
        {
            throw Unexpected(type);
        }

        var head = _owed.First;
        var simple = head.Type is Frontend.Query or Frontend.FunctionCall;
        var answers = (type, head.Type) switch
        {
            (Backend.ReadyForQuery, Frontend.Sync) => Answer.Completes,
            (Backend.ReadyForQuery, _) when simple => Answer.Completes,
            (Backend.ParseComplete, Frontend.Parse) => Answer.Completes,
            (Backend.BindComplete, Frontend.Bind) => Answer.Completes,
            (Backend.CloseComplete, Frontend.Close) => Answer.Completes,
            (Backend.ParameterDescription, Frontend.Describe) => Answer.Continues,
            (Backend.RowDescription or Backend.NoData, Frontend.Describe) => Answer.Completes,
            (Backend.RowDescription, Frontend.Query) => Answer.Continues,
            (Backend.FunctionCallResponse, Frontend.FunctionCall) => Answer.Continues,
            (Backend.CommandComplete or Backend.EmptyQuery or Backend.PortalSuspended, Frontend.Execute) =>
                Answer.Completes,
            (Backend.CommandComplete or Backend.EmptyQuery, Frontend.Query) => Answer.Continues,
            (Backend.DataRow or Backend.CopyInResponse or Backend.CopyOutResponse or Backend.CopyData
                or Backend.CopyDone, Frontend.Execute or Frontend.Query) => Answer.Continues,
            _ => throw Unexpected(type),
        };

        if (type == Backend.CommandComplete)
        {
            NoteCommand(body, head);
        }

        if (type == Backend.CopyInResponse)
        {
            StartCopyIn();
        }

        if (answers == Answer.Completes)
        {
            _owed.RemoveFirst();
            if (type == Backend.ReadyForQuery)
            {
                Status = body.Length == 1 ? (char)body[0] : throw new ProtocolException("ReadyForQuery has a wrong length.");
                statements?.Discard(head.Change); // Does nothing if the DEALLOCATE succeeded.
                SkipLateCopyMessages();
            }
            else
            {
                statements?.Confirm(head.Change);
            }
        }

        return head.Hidden ? ReplyAction.Hide : ReplyAction.Forward;
    }

    private void HandleError()
    {
        InCopyIn = false;
        if (_owed.Count == 0 || _owed.First.Type is Frontend.Sync or Frontend.Query or Frontend.FunctionCall)
        {
            return; // ReadyForQuery still follows, or the connection is about to end.
        }

        // The server throws away the rest of the batch, whatever is in it.
        while (_owed.Count > 0 && _owed.First.Type != Frontend.Sync)
        {
            statements?.Discard(_owed.First.Change);
            _owed.RemoveFirst();
        }

        _skipping = _owed.Count == 0;
        _batchOpen &= !_skipping;
    }

    /// <summary>The server now reads COPY data. Some of what follows may have been sent already.</summary>
    private void StartCopyIn()
    {
        InCopyIn = true;
        var copy = _owed.First;
        _owed.RemoveFirst();
        while (InCopyIn && _owed.Count > 0)
        {
            var next = _owed.First.Type;
            if (next is not (Frontend.CopyData or Frontend.CopyDone or Frontend.CopyFail or Frontend.Sync))
            {
                break; // Not allowed here. The server will end the connection.
            }

            IsCountable &= next != Frontend.Sync;
            InCopyIn = next is not (Frontend.CopyDone or Frontend.CopyFail);
            _owed.RemoveFirst();
        }

        _owed.AddFirst(copy);
    }

    /// <summary>Outside a COPY the server drops these messages without an answer.</summary>
    private void SkipLateCopyMessages()
    {
        while (_owed.Count > 0 && _owed.First.Type is Frontend.CopyData or Frontend.CopyDone or Frontend.CopyFail)
        {
            _owed.RemoveFirst();
        }
    }

    private void NoteCommand(ReadOnlySpan<byte> body, Entry head)
    {
        if (body.StartsWith("DISCARD ALL\0"u8) || body.StartsWith("DEALLOCATE ALL\0"u8))
        {
            statements?.Clear();
        }
        else if (head.Type == Frontend.Query && body.StartsWith("DEALLOCATE\0"u8))
        {
            statements?.Confirm(head.Change);
        }
    }

    private ProtocolException Unexpected(byte type) =>
        new($"Message '{(char)type}' from PostgreSQL does not answer " +
            (_owed.Count == 0 ? "any request." : $"the oldest open request '{(char)_owed.First.Type}'."));

    private enum Answer
    {
        Continues,
        Completes,
    }

    private readonly record struct Entry(byte Type, StatementChange? Change, bool Hidden);
}
