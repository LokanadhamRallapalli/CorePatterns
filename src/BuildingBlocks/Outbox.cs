using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BuildingBlocks;

/// <summary>Transactional outbox row, written in the same transaction as the business change.</summary>
public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public string Topic { get; set; } = default!;
    public string Key { get; set; } = default!;
    public string Payload { get; set; } = default!;
    public DateTimeOffset OccurredAt { get; set; }
    public DateTimeOffset? ProcessedAt { get; set; }
}

public static class OutboxModel
{
    /// <summary>Maps outbox and inbox to fixed snake_case tables so the relay's raw SQL works in every service.</summary>
    public static void ConfigureMessaging(this ModelBuilder b)
    {
        b.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox");
            e.HasKey(x => x.Id);
            e.Property(x => x.Id).HasColumnName("id");
            e.Property(x => x.Topic).HasColumnName("topic");
            e.Property(x => x.Key).HasColumnName("key");
            e.Property(x => x.Payload).HasColumnName("payload");
            e.Property(x => x.OccurredAt).HasColumnName("occurred_at");
            e.Property(x => x.ProcessedAt).HasColumnName("processed_at");
            e.HasIndex(x => x.ProcessedAt);
        });

        b.Entity<InboxMessage>(e =>
        {
            e.ToTable("inbox");
            e.HasKey(x => x.EventId);
            e.Property(x => x.EventId).HasColumnName("event_id");
            e.Property(x => x.ProcessedAt).HasColumnName("processed_at");
        });
    }

    /// <summary>Stage an event for publication. It is sent only if the surrounding transaction commits.</summary>
    public static void Publish(this DbContext db, string topic, EventEnvelope evt) =>
        db.Set<OutboxMessage>().Add(new OutboxMessage
        {
            Id = evt.EventId,
            Topic = topic,
            Key = evt.PartitionKey,
            Payload = evt.ToJson(),
            OccurredAt = evt.OccurredAt
        });
}

/// <summary>
/// Polling outbox relay. FOR UPDATE SKIP LOCKED lets several instances share the work.
/// Note: with several relays, ordering across a partition key is best effort. For strict
/// per-key ordering at scale, replace this with CDC (for example Debezium).
/// </summary>
public sealed class OutboxRelay<TDb>(IServiceScopeFactory scopes, KafkaPublisher publisher, ILogger<OutboxRelay<TDb>> log)
    : BackgroundService where TDb : DbContext
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var sent = 0;
            try
            {
                sent = await RelayBatchAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                log.LogWarning(ex, "Outbox relay failed; retrying");
                sent = 0;
            }

            if (sent == 0)
            {
                try { await Task.Delay(100, ct); }
                catch (OperationCanceledException) { break; }
            }
        }
    }

    private async Task<int> RelayBatchAsync(CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TDb>();
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        var batch = await db.Set<OutboxMessage>()
            .FromSqlRaw("SELECT * FROM outbox WHERE processed_at IS NULL ORDER BY occurred_at LIMIT 500 FOR UPDATE SKIP LOCKED")
            .ToListAsync(ct);
        if (batch.Count == 0) return 0;

        // At-least-once: publish first, mark processed after. A crash in between causes a
        // re-publish, which idempotent consumers absorb.
        await publisher.PublishBatchAsync(batch.Select(m => (m.Topic, m.Key, m.Payload)), ct);

        var now = DateTimeOffset.UtcNow;
        foreach (var m in batch) m.ProcessedAt = now;
        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        return batch.Count;
    }
}
