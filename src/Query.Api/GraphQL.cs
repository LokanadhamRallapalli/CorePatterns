using BuildingBlocks;
using GreenDonut;
using HotChocolate;
using HotChocolate.Execution;
using HotChocolate.Subscriptions;
using HotChocolate.Types;
using Microsoft.EntityFrameworkCore;

namespace Query.Api;

public sealed record OrderPage(IReadOnlyList<OrderSummary> Items, string? NextCursor);

// Resolvers run in parallel, so each one uses its own scope: a DbContext is not thread-safe.
public sealed class OrderQueries
{
    public async Task<OrderSummary?> GetOrder(Guid id, [Service] IServiceScopeFactory scopes, CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        return await scope.ServiceProvider.GetRequiredService<ReadDb>().Orders.AsNoTracking().FirstOrDefaultAsync(o => o.Id == id, ct);
    }

    public async Task<OrderPage> GetOrders(string? after, int? first, [Service] IServiceScopeFactory scopes, CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        IQueryable<OrderSummary> query = scope.ServiceProvider.GetRequiredService<ReadDb>().Orders.AsNoTracking();
        if (after is not null)
        {
            if (!Cursor.TryDecode(after, out var at, out var last)) throw new GraphQLException("Invalid cursor.");
            query = query.Where(o => o.CreatedAt < at || (o.CreatedAt == at && o.Id.CompareTo(last) < 0));
        }
        var size = Math.Clamp(first ?? 25, 1, 100);
        var items = await query.OrderByDescending(o => o.CreatedAt).ThenByDescending(o => o.Id).Take(size + 1).ToListAsync(ct);
        var more = items.Count > size;
        if (more) items.RemoveAt(size);
        return new OrderPage(items, more ? Cursor.Encode(items[^1].CreatedAt, items[^1].Id) : null);
    }
}

[ExtendObjectType(typeof(OrderSummary))]
public sealed class OrderSummaryExtensions
{
    // 100 orders with lines = 1 lines query, not 100.
    public async Task<OrderLineView[]> GetLines([Parent] OrderSummary order, LinesByOrderDataLoader loader, CancellationToken ct) =>
        await loader.LoadAsync(order.Id, ct) ?? [];
}

public sealed class LinesByOrderDataLoader(IServiceScopeFactory scopes, IBatchScheduler scheduler, DataLoaderOptions options)
    : GroupedDataLoader<Guid, OrderLineView>(scheduler, options)
{
    protected override async Task<ILookup<Guid, OrderLineView>> LoadGroupedBatchAsync(IReadOnlyList<Guid> keys, CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<ReadDb>();
        var lines = await db.Lines.AsNoTracking().Where(l => keys.Contains(l.OrderId)).ToListAsync(ct);
        return lines.ToLookup(l => l.OrderId);
    }
}

public sealed class OrderSubscriptions
{
    [Subscribe]
    [Topic("order-{orderId}")]
    public OrderSummary OrderUpdated(Guid orderId, [EventMessage] OrderSummary order) => order;
}
