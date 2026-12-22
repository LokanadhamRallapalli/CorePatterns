using System.Collections.Concurrent;
using BuildingBlocks;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Http.Resilience;
using Payments.Service;
using Polly;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<PaymentsDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));
builder.Services.AddOutboxRelay<PaymentsDb>();
builder.Services.AddDbReadyCheck<PaymentsDb>();
builder.Services.AddHostedService<PaymentsConsumer>();

builder.Services.AddHttpClient<ProviderClient>(c => c.BaseAddress = new Uri(builder.Configuration["Provider:BaseUrl"] ?? "http://localhost:8080"))
    .AddResilienceHandler("provider", p =>
    {
        p.AddConcurrencyLimiter(permitLimit: 50, queueLimit: 100);  // bulkhead
        p.AddTimeout(TimeSpan.FromSeconds(4));                      // total budget
        p.AddRetry(new HttpRetryStrategyOptions
        {
            MaxRetryAttempts = 3,
            Delay = TimeSpan.FromMilliseconds(150),
            BackoffType = DelayBackoffType.Exponential,
            UseJitter = true
        });
        p.AddCircuitBreaker(new HttpCircuitBreakerStrategyOptions
        {
            SamplingDuration = TimeSpan.FromSeconds(20),
            FailureRatio = 0.5,
            MinimumThroughput = 10,
            BreakDuration = TimeSpan.FromSeconds(5)
        });
        p.AddTimeout(TimeSpan.FromMilliseconds(800));               // per attempt
    });

var app = builder.Build();
await app.EnsureDatabaseAsync<PaymentsDb>();
app.MapStandardHealth();

// --- Simulated external payment provider (demo only; point Provider:BaseUrl at a real one) ---
var charges = new ConcurrentDictionary<Guid, string>();
app.MapPost("/provider/charge", async (ChargeRequest req, IConfiguration cfg) =>
{
    await Task.Delay(Random.Shared.Next(20, 120));
    if (Random.Shared.NextDouble() < cfg.GetValue("Provider:FailureRate", 0.10)) return Results.StatusCode(503);

    var result = charges.GetOrAdd(req.OrderId, _ =>
        Random.Shared.NextDouble() < cfg.GetValue("Provider:DeclineRate", 0.05) ? "declined" : $"psp_{Guid.NewGuid():n}");
    return result is "declined" or "voided" ? Results.StatusCode(402) : Results.Ok(new ChargeResponse(result));
});
app.MapPost("/provider/void", (ChargeRequest req) =>
{
    charges[req.OrderId] = "voided"; // also blocks a late charge with the same key
    return Results.Ok();
});

app.Run();
