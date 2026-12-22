using BuildingBlocks;
using Inventory.Service;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<InventoryDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));
builder.Services.AddOutboxRelay<InventoryDb>();
builder.Services.AddDbReadyCheck<InventoryDb>();
builder.Services.AddHostedService<InventoryConsumer>();

var app = builder.Build();
await app.EnsureDatabaseAsync<InventoryDb>(async (db, ct) =>
{
    if (await db.Stock.AnyAsync(ct)) return;
    for (var i = 1; i <= 5; i++) db.Stock.Add(new Stock { Sku = $"SKU-{i:000}", Available = 100_000 });
    db.Stock.Add(new Stock { Sku = "SKU-RARE", Available = 1 }); // for trying the out-of-stock path
    await db.SaveChangesAsync(ct);
});
app.MapStandardHealth();
app.MapGet("/stock", async (InventoryDb db, CancellationToken ct) => await db.Stock.AsNoTracking().OrderBy(s => s.Sku).ToListAsync(ct));
app.Run();
