using BuildingBlocks;
using HotChocolate.Subscriptions;
using Microsoft.EntityFrameworkCore;

namespace Query.Api;

/// <summary>Denormalized CQRS read model, built only from events and safe to rebuild from the log.</summary>
public sealed class OrderSummary
{
    public Guid Id { get; set; }
    public Guid CustomerId { get; set; }
    public decimal Total { get; set; }
    public string Status { get; set; } = "Pending";
    public string? CancelReason { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
}

public sealed class OrderLineView
{
    public Guid Id { get; set; }
    public Guid OrderId { get; set; }
    public string Sku { get; set; } = default!;
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
}

public sealed class ReadDb(DbContextOptions<ReadDb> options) : DbContext(options)
{
    public DbSet<OrderSummary> Orders => Set<OrderSummary>();
    public DbSet<OrderLineView> Lines => Set<OrderLineView>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.ConfigureMessaging();
        b.Entity<OrderSummary>(e =>
        {
            e.HasKey(x => x.Id);
            e.Property(x => x.Total).HasPrecision(18, 2);
            e.HasIndex(x => new { x.CreatedAt, x.Id });
        });
        b.Entity<OrderLineView>(e =>
        {
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).ValueGeneratedNever();
            e.Property(x => x.UnitPrice).HasPrecision(18, 2);
            e.HasIndex(x => x.OrderId);
        });
    }
}

public sealed class ProjectionConsumer(
    IServiceScopeFactory scopes, KafkaPublisher publisher, IConfiguration cfg, ILogger<ProjectionConsumer> log)
    : KafkaConsumerService(scopes, publisher, cfg, log)
{
    protected override string GroupId => "query-projection";
    protected override string[] Subscriptions => [Topics.Orders, Topics.Inventory, Topics.Payments];

    // Events from different topics can arrive in any order, so a status only ever moves forward.
    private static int Rank(string status) => status switch
    {
        "Pending" => 0, "InventoryReserved" => 1, "PaymentCaptured" => 2, _ => 3
    };

    protected override async Task HandleAsync(IServiceProvider services, string topic, EventEnvelope evt, CancellationToken ct)
    {
        var db = services.GetRequiredService<ReadDb>();
        var id = Guid.Parse(evt.PartitionKey);
        OrderSummary? summary = null;

        var applied = await db.ProcessOnceAsync(evt.EventId, async () =>
        {
            // Row lock prevents lost updates between consumers. If two race to insert, one
            // fails on the primary key, rolls back and succeeds on retry.
            summary = await db.Orders
                .FromSqlInterpolated($"SELECT * FROM \"Orders\" WHERE \"Id\" = {id} FOR UPDATE")
                .SingleOrDefaultAsync(ct);
            if (summary is null)
                db.Orders.Add(summary = new OrderSummary { Id = id, CreatedAt = evt.OccurredAt });

            switch (evt.Type)
            {
                case EventTypes.OrderPlaced:
                    var placed = evt.Read<OrderPlaced>();
                    summary.CustomerId = placed.CustomerId;
                    summary.Total = placed.Total;
                    summary.CreatedAt = evt.OccurredAt;
                    db.Lines.AddRange(placed.Lines.Select(l => new OrderLineView
                        { Id = Guid.NewGuid(), OrderId = id, Sku = l.Sku, Quantity = l.Quantity, UnitPrice = l.UnitPrice }));
                    break;
                case EventTypes.InventoryReserved: Advance("InventoryReserved"); break;
                case EventTypes.PaymentCaptured: Advance("PaymentCaptured"); break;
                case EventTypes.OrderCompleted: Advance("Completed"); break;
                case EventTypes.OrderCancelled:
                    Advance("Cancelled");
                    summary.CancelReason = evt.Read<OrderCancelled>().Reason;
                    break;
            }
            if (evt.OccurredAt > summary.UpdatedAt) summary.UpdatedAt = evt.OccurredAt;

            void Advance(string status)
            {
                if (Rank(status) > Rank(summary!.Status)) summary.Status = status;
            }
        }, ct);

        if (applied && summary is not null)
            await services.GetRequiredService<ITopicEventSender>().SendAsync($"order-{id}", summary, ct);
    }
}
