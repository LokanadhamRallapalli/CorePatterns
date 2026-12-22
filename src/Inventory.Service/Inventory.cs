using System.Text.Json;
using BuildingBlocks;
using Microsoft.EntityFrameworkCore;

namespace Inventory.Service;

public sealed class Stock
{
    public string Sku { get; set; } = default!;
    public int Available { get; set; }
    public int Reserved { get; set; }
}

public sealed class Reservation
{
    public Guid OrderId { get; set; }
    public string QuantitiesJson { get; set; } = "{}";
    public bool Released { get; set; }
}

public sealed class InventoryDb(DbContextOptions<InventoryDb> options) : DbContext(options)
{
    public DbSet<Stock> Stock => Set<Stock>();
    public DbSet<Reservation> Reservations => Set<Reservation>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.ConfigureMessaging();
        b.Entity<Stock>(e =>
        {
            e.ToTable("stock");
            e.HasKey(x => x.Sku);
            e.Property(x => x.Sku).HasColumnName("sku");
            e.Property(x => x.Available).HasColumnName("available");
            e.Property(x => x.Reserved).HasColumnName("reserved");
        });
        b.Entity<Reservation>().HasKey(x => x.OrderId);
    }

    /// <summary>Locks rows in SKU order, so concurrent orders cannot deadlock or oversell.</summary>
    public Task<Dictionary<string, Stock>> LockStockAsync(string[] skus, CancellationToken ct) =>
        Stock.FromSqlInterpolated($"SELECT * FROM stock WHERE sku = ANY({skus}) ORDER BY sku FOR UPDATE")
            .ToDictionaryAsync(s => s.Sku, ct);
}

public sealed class InventoryConsumer(
    IServiceScopeFactory scopes, KafkaPublisher publisher, IConfiguration cfg, ILogger<InventoryConsumer> log)
    : KafkaConsumerService(scopes, publisher, cfg, log)
{
    protected override string GroupId => "inventory";
    protected override string[] Subscriptions => [Topics.Orders, Topics.InventoryCommands];

    protected override async Task HandleAsync(IServiceProvider services, string topic, EventEnvelope evt, CancellationToken ct)
    {
        var db = services.GetRequiredService<InventoryDb>();
        if (evt.Type == EventTypes.OrderPlaced)
            await db.ProcessOnceAsync(evt.EventId, () => ReserveAsync(db, evt, ct), ct);
        else if (evt.Type == EventTypes.ReleaseInventory)
            await db.ProcessOnceAsync(evt.EventId, () => ReleaseAsync(db, evt.Read<ReleaseInventory>().OrderId, ct), ct);
    }

    private static async Task ReserveAsync(InventoryDb db, EventEnvelope evt, CancellationToken ct)
    {
        var order = evt.Read<OrderPlaced>();
        var needed = order.Lines.GroupBy(l => l.Sku).ToDictionary(g => g.Key, g => g.Sum(l => l.Quantity));
        var stock = await db.LockStockAsync([.. needed.Keys], ct);

        var missing = needed.Where(n => !stock.TryGetValue(n.Key, out var s) || s.Available < n.Value).Select(n => n.Key).ToList();
        if (missing.Count > 0)
        {
            Reply(EventTypes.InventoryRejected, new InventoryRejected(order.OrderId, "Out of stock: " + string.Join(", ", missing)));
            return;
        }

        foreach (var (sku, quantity) in needed)
        {
            stock[sku].Available -= quantity;
            stock[sku].Reserved += quantity;
        }
        db.Reservations.Add(new Reservation { OrderId = order.OrderId, QuantitiesJson = JsonSerializer.Serialize(needed) });
        Reply(EventTypes.InventoryReserved, new InventoryReserved(order.OrderId));

        void Reply<T>(string type, T payload) =>
            db.Publish(Topics.Inventory, EventEnvelope.Create(type, evt.PartitionKey, payload, evt.CorrelationId));
    }

    private static async Task ReleaseAsync(InventoryDb db, Guid orderId, CancellationToken ct)
    {
        var reservation = await db.Reservations.FindAsync([orderId], ct);
        if (reservation is null || reservation.Released) return;

        var quantities = JsonSerializer.Deserialize<Dictionary<string, int>>(reservation.QuantitiesJson)!;
        var stock = await db.LockStockAsync([.. quantities.Keys], ct);
        foreach (var (sku, quantity) in quantities)
        {
            stock[sku].Available += quantity;
            stock[sku].Reserved -= quantity;
        }
        reservation.Released = true;
    }
}
