using System.Net;
using BuildingBlocks;
using Microsoft.EntityFrameworkCore;

namespace Payments.Service;

public sealed class Payment
{
    public Guid OrderId { get; set; }
    public decimal Amount { get; set; }
    public string Status { get; set; } = default!; // Captured | Failed
    public string? Reference { get; set; }
    public string? FailureReason { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
}

public sealed class PaymentsDb(DbContextOptions<PaymentsDb> options) : DbContext(options)
{
    public DbSet<Payment> Payments => Set<Payment>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.ConfigureMessaging();
        b.Entity<Payment>(e =>
        {
            e.HasKey(x => x.OrderId);
            e.Property(x => x.Amount).HasPrecision(18, 2);
        });
    }
}

public sealed class PaymentDeclinedException(string message) : Exception(message);

public sealed record ChargeRequest(Guid OrderId, decimal Amount);
public sealed record ChargeResponse(string Reference);

/// <summary>Typed client for the external provider. Its resilience pipeline is configured in Program.cs.</summary>
public sealed class ProviderClient(HttpClient http)
{
    public async Task<string> ChargeAsync(Guid orderId, decimal amount, CancellationToken ct)
    {
        using var res = await PostAsync("/provider/charge", orderId, amount, ct);
        if (res.StatusCode == HttpStatusCode.PaymentRequired) throw new PaymentDeclinedException("Payment declined");
        res.EnsureSuccessStatusCode();
        return (await res.Content.ReadFromJsonAsync<ChargeResponse>(ct))!.Reference;
    }

    public async Task VoidAsync(Guid orderId, CancellationToken ct)
    {
        using var res = await PostAsync("/provider/void", orderId, 0, ct);
        res.EnsureSuccessStatusCode();
    }

    // The order id is the provider's idempotency key, which is what makes retrying these POSTs safe.
    private async Task<HttpResponseMessage> PostAsync(string path, Guid orderId, decimal amount, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, path) { Content = JsonContent.Create(new ChargeRequest(orderId, amount)) };
        req.Headers.Add("Idempotency-Key", orderId.ToString());
        return await http.SendAsync(req, ct);
    }
}

public sealed class PaymentsConsumer(
    IServiceScopeFactory scopes, KafkaPublisher publisher, IConfiguration cfg, ILogger<PaymentsConsumer> log)
    : KafkaConsumerService(scopes, publisher, cfg, log)
{
    protected override string GroupId => "payments";
    protected override string[] Subscriptions => [Topics.PaymentCommands];

    protected override async Task HandleAsync(IServiceProvider services, string topic, EventEnvelope evt, CancellationToken ct)
    {
        var db = services.GetRequiredService<PaymentsDb>();
        var provider = services.GetRequiredService<ProviderClient>();

        if (evt.Type == EventTypes.VoidPayment)
        {
            await provider.VoidAsync(evt.Read<VoidPayment>().OrderId, ct); // idempotent; retried, then dead-lettered
            return;
        }
        if (evt.Type != EventTypes.CapturePayment) return;

        var cmd = evt.Read<CapturePayment>();
        if (await db.Payments.AnyAsync(p => p.OrderId == cmd.OrderId, ct)) return; // already decided

        // Call the provider OUTSIDE the database transaction so slow calls never hold locks.
        string? reference = null, failure = null;
        var outcomeUnknown = false;
        try
        {
            reference = await provider.ChargeAsync(cmd.OrderId, cmd.Amount, ct);
        }
        catch (PaymentDeclinedException ex)
        {
            failure = ex.Message;
        }
        catch (Exception) when (!ct.IsCancellationRequested)
        {
            failure = "Payment provider unavailable"; // timeout, open circuit, bulkhead full, 5xx after retries
            outcomeUnknown = true;
        }

        await db.ProcessOnceAsync(evt.EventId, () =>
        {
            db.Payments.Add(new Payment
            {
                OrderId = cmd.OrderId, Amount = cmd.Amount, Status = failure is null ? "Captured" : "Failed",
                Reference = reference, FailureReason = failure, CreatedAt = DateTimeOffset.UtcNow
            });
            db.Publish(Topics.Payments, failure is null
                ? EventEnvelope.Create(EventTypes.PaymentCaptured, evt.PartitionKey, new PaymentCaptured(cmd.OrderId, reference!), evt.CorrelationId)
                : EventEnvelope.Create(EventTypes.PaymentFailed, evt.PartitionKey, new PaymentFailed(cmd.OrderId, failure), evt.CorrelationId));

            // A timed-out charge may still have gone through, so void it rather than bill a cancelled order.
            if (outcomeUnknown)
                db.Publish(Topics.PaymentCommands, EventEnvelope.Create(EventTypes.VoidPayment, evt.PartitionKey, new VoidPayment(cmd.OrderId), evt.CorrelationId));
            return Task.CompletedTask;
        }, ct);
    }
}
