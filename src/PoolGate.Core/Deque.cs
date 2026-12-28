namespace PoolGate.Core;

/// <summary>A ring buffer that grows. The queue of the ledger needs both ends and must not allocate per message.</summary>
internal sealed class Deque<T>
{
    private T[] _items = new T[8];
    private int _head;

    public int Count { get; private set; }

    public T First => Count > 0 ? _items[_head] : throw new InvalidOperationException("Empty.");

    public T Last => Count > 0 ? _items[(_head + Count - 1) % _items.Length] : throw new InvalidOperationException("Empty.");

    public void AddLast(T item)
    {
        Grow();
        _items[(_head + Count) % _items.Length] = item;
        Count++;
    }

    public void AddFirst(T item)
    {
        Grow();
        _head = (_head + _items.Length - 1) % _items.Length;
        _items[_head] = item;
        Count++;
    }

    public void RemoveFirst()
    {
        _items[_head] = default!;
        _head = (_head + 1) % _items.Length;
        Count--;
    }

    private void Grow()
    {
        if (Count < _items.Length)
        {
            return;
        }

        var larger = new T[_items.Length * 2];
        for (var i = 0; i < Count; i++)
        {
            larger[i] = _items[(_head + i) % _items.Length];
        }

        _items = larger;
        _head = 0;
    }
}
