using System.Security.Cryptography;
using System.Text.Json;
using BuildingBlocks;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Orders.Api;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<OrdersDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));
builder.Services.AddOutboxRelay<OrdersDb>();
builder.Services.AddDbReadyCheck<OrdersDb>();
builder.Services.AddHostedService<OrderSagaConsumer>();

var app = builder.Build();
await app.EnsureDatabaseAsync<OrdersDb>();
app.MapStandardHealth();

// Command: idempotent, returns 202 at once; the saga finishes the work asynchronously.
app.MapPost("/api/orders", async (
    PlaceOrderRequest req,
    [FromHeader(Name = "Idempotency-Key")] string? key,
    [FromHeader(Name = "X-Correlation-Id")] string? correlationId,
    OrdersDb db, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(key) || key.Length > 200)
        return Results.Problem("An Idempotency-Key header (max 200 characters) is required.", statusCode: 400);
    if (req.Lines is not { Count: > 0 and <= 100 } lines
        || lines.Any(l => string.IsNullOrWhiteSpace(l.Sku) || l.Quantity is <= 0 or > 10_000 || l.UnitPrice is < 0 or > 1_000_000))
        return Results.Problem("Provide 1 to 100 lines with a SKU, quantity 1 to 10000 and a valid price.", statusCode: 400);

    var hash = Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(req)));
    if (await ReplayAsync() is { } replay) return replay;

    var now = DateTimeOffset.UtcNow;
    var order = new Order
    {
        Id = Guid.CreateVersion7(),
        CustomerId = req.CustomerId,
        Total = decimal.Round(lines.Sum(l => l.Quantity * l.UnitPrice), 2),
        LinesJson = JsonSerializer.Serialize(lines),
        CreatedAt = now,
        UpdatedAt = now
    };
    db.Orders.Add(order);
    db.IdempotencyKeys.Add(new IdempotencyRecord { Key = key, RequestHash = hash, OrderId = order.Id, CreatedAt = now });
    db.Publish(Topics.Orders, EventEnvelope.Create(EventTypes.OrderPlaced, order.Id.ToString(),
        new OrderPlaced(order.Id, order.CustomerId, order.Total, lines), correlationId));

    try
    {
        await db.SaveChangesAsync(ct); // one transaction: order + key + outbox
    }
    catch (DbUpdateException ex) when (ex.IsUniqueViolation())
    {
        db.ChangeTracker.Clear(); // a concurrent request with the same key won
        return await ReplayAsync() ?? Results.Conflict();
    }
    return Results.Accepted($"/api/orders/{order.Id}", new { id = order.Id, status = order.Status });

    async Task<IResult?> ReplayAsync()
    {
        var saved = await db.IdempotencyKeys.AsNoTracking().FirstOrDefaultAsync(k => k.Key == key, ct);
        if (saved is null) return null;
        if (saved.RequestHash != hash)
            return Results.Problem("This Idempotency-Key was used with a different request.", statusCode: 422);
        var existing = await db.Orders.AsNoTracking().FirstAsync(o => o.Id == saved.OrderId, ct);
        return Results.Accepted($"/api/orders/{existing.Id}", new { id = existing.Id, status = existing.Status });
    }
});

app.MapGet("/api/orders/{id:guid}", async (Guid id, OrdersDb db, CancellationToken ct) =>
    await db.Orders.AsNoTracking().FirstOrDefaultAsync(o => o.Id == id, ct) is { } o
        ? Results.Ok(ToView(o)) : Results.NotFound());

app.MapGet("/api/orders", async (string? cursor, int? limit, OrdersDb db, CancellationToken ct) =>
{
    IQueryable<Order> query = db.Orders.AsNoTracking();
    if (cursor is not null)
    {
        if (!Cursor.TryDecode(cursor, out var at, out var last))
            return Results.Problem("Invalid cursor.", statusCode: 400);
        query = query.Where(o => o.CreatedAt < at || (o.CreatedAt == at && o.Id.CompareTo(last) < 0));
    }
    var size = Math.Clamp(limit ?? 25, 1, 100);
    var items = await query.OrderByDescending(o => o.CreatedAt).ThenByDescending(o => o.Id).Take(size + 1).ToListAsync(ct);
    var more = items.Count > size;
    if (more) items.RemoveAt(size);
    return Results.Ok(new
    {
        items = items.Select(ToView),
        nextCursor = more ? Cursor.Encode(items[^1].CreatedAt, items[^1].Id) : null
    });
});

app.Run();

static OrderView ToView(Order o) => new(o.Id, o.CustomerId, o.Total, o.Status, o.CancelReason, o.CreatedAt, o.UpdatedAt);

public sealed record PlaceOrderRequest(Guid CustomerId, List<OrderLine>? Lines);
public sealed record OrderView(Guid Id, Guid CustomerId, decimal Total, string Status, string? CancelReason,
    DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt);
