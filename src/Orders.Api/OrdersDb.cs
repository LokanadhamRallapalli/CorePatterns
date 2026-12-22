using BuildingBlocks;
using Microsoft.EntityFrameworkCore;

namespace Orders.Api;

public static class OrderStatus
{
    public const string Pending = "Pending";
    public const string InventoryReserved = "InventoryReserved";
    public const string Completed = "Completed";
    public const string Cancelled = "Cancelled";
}

/// <summary>Order aggregate. Status doubles as the persisted saga state.</summary>
public sealed class Order
{
    public Guid Id { get; set; }
    public Guid CustomerId { get; set; }
    public decimal Total { get; set; }
    public string Status { get; set; } = OrderStatus.Pending;
    public string? CancelReason { get; set; }
    public string LinesJson { get; set; } = "[]";
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
}

public sealed class IdempotencyRecord
{
    public string Key { get; set; } = default!;
    public string RequestHash { get; set; } = default!;
    public Guid OrderId { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}

public sealed class OrdersDb(DbContextOptions<OrdersDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<IdempotencyRecord> IdempotencyKeys => Set<IdempotencyRecord>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.ConfigureMessaging();
        b.Entity<Order>(e =>
        {
            e.HasKey(x => x.Id);
            e.Property(x => x.Total).HasPrecision(18, 2);
            e.HasIndex(x => new { x.CreatedAt, x.Id });
        });
        b.Entity<IdempotencyRecord>(e =>
        {
            e.HasKey(x => x.Key);
            e.Property(x => x.Key).HasMaxLength(200);
        });
    }
}
