using System.Collections.Concurrent;
using System.Threading.Channels;
namespace EventUi;

public sealed record OrderEvent(int OrderId, int Version, string Status, Guid CommandId);
public sealed record OrderRow(int OrderId, int Version, string Status);

/// Fans events out to the live components on this web node. In production a consumer
/// feeds it from the broker. EVERY web node must see every event, so each node uses its
/// own consumer group (or the nodes share a backplane).
public sealed class OrderFeed
{
    private readonly ConcurrentDictionary<Guid, (Action<OrderEvent> OnEvent, Action OnGap)> _subscribers = new();
    public int SubscriberCount => _subscribers.Count;

    public IDisposable Subscribe(Action<OrderEvent> onEvent, Action onGap)
    {
        var id = Guid.NewGuid();
        _subscribers[id] = (onEvent, onGap);
        return new Subscription(() => _subscribers.TryRemove(id, out _));
    }

    public void Publish(OrderEvent e)
    {
        foreach (var s in _subscribers.Values) s.OnEvent(e);   // handlers must not block
    }

    /// Call after the broker or SignalR connection was lost and restored: events may be missing.
    public void ReportGap() { foreach (var s in _subscribers.Values) s.OnGap(); }

    private sealed class Subscription(Action dispose) : IDisposable
    {
        public void Dispose() => dispose();
    }
}

/// State behind one live view. Safe against duplicates, reordering and the
/// snapshot/stream race, because an order only ever moves to a higher version.
public sealed class OrderViewState
{
    private readonly Lock _gate = new();
    private readonly SortedDictionary<int, OrderRow> _rows = [];
    private bool _dirty;

    public bool Apply(OrderEvent e) => Merge(new OrderRow(e.OrderId, e.Version, e.Status));

    public void ApplySnapshot(IEnumerable<OrderRow> rows) { foreach (var r in rows) Merge(r); }

    private bool Merge(OrderRow next)
    {
        lock (_gate)
        {
            if (_rows.TryGetValue(next.OrderId, out var current) && current.Version >= next.Version) return false;
            _rows[next.OrderId] = next;
            return _dirty = true;
        }
    }

    /// Returns true once per batch of changes, so many events cost one render.
    public bool TakeDirty() { lock (_gate) { var d = _dirty; _dirty = false; return d; } }
    public OrderRow[] Rows() { lock (_gate) return [.. _rows.Values]; }
}

public interface IOrderReadModel { Task<IReadOnlyList<OrderRow>> GetSnapshotAsync(CancellationToken ct); }
public interface IOrderCommands { ValueTask<bool> TryAdvanceAsync(int orderId, Guid commandId, CancellationToken ct); }

/// In-memory stand-in for the write service, outbox, broker and projection.
public sealed class DemoBackend(OrderFeed feed) : BackgroundService, IOrderReadModel, IOrderCommands
{
    private static readonly string[] Steps = ["Placed", "Paid", "Packed", "Shipped", "Delivered"];
    private readonly ConcurrentDictionary<int, OrderRow> _rows =
        new(Enumerable.Range(1, 5).Select(i => KeyValuePair.Create(i, new OrderRow(i, 1, Steps[0]))));
    private readonly ConcurrentDictionary<Guid, byte> _inbox = new();
    private readonly Channel<(int OrderId, Guid CommandId)> _queue =
        Channel.CreateBounded<(int, Guid)>(new BoundedChannelOptions(100) { FullMode = BoundedChannelFullMode.Wait });

    public Task<IReadOnlyList<OrderRow>> GetSnapshotAsync(CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<OrderRow>>([.. _rows.Values]);

    // Bounded queue: a full queue rejects at once instead of making the user wait.
    public ValueTask<bool> TryAdvanceAsync(int orderId, Guid commandId, CancellationToken ct) =>
        ValueTask.FromResult(_queue.Writer.TryWrite((orderId, commandId)));

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        await foreach (var (orderId, commandId) in _queue.Reader.ReadAllAsync(ct))
        {
            if (!_inbox.TryAdd(commandId, 0)) continue;             // idempotent command
            await Task.Delay(300, ct);                               // simulated processing
            var row = _rows[orderId];
            var next = row with { Version = row.Version + 1, Status = Steps[Math.Min(row.Version, Steps.Length - 1)] };
            _rows[orderId] = next;                                   // read model first, then the event
            var e = new OrderEvent(orderId, next.Version, next.Status, commandId);
            feed.Publish(e);
            feed.Publish(e);                                         // at-least-once: a duplicate on purpose
        }
    }
}
