using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace BuildingBlocks;

/// <summary>Inbox row: one per processed event id. The primary key is what makes consumers idempotent.</summary>
public sealed class InboxMessage
{
    public Guid EventId { get; set; }
    public DateTimeOffset ProcessedAt { get; set; }
}

public static class Idempotency
{
    public static bool IsUniqueViolation(this DbUpdateException ex) =>
        ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation };

    /// <summary>
    /// Idempotent consumer. Claims the event id in the inbox, runs the work and commits both in ONE
    /// transaction. Returns false if the event was already processed (duplicate delivery).
    /// If <paramref name="work"/> throws, everything (including the inbox claim) rolls back and the
    /// message can safely be retried.
    /// </summary>
    public static async Task<bool> ProcessOnceAsync(this DbContext db, Guid eventId, Func<Task> work, CancellationToken ct)
    {
        // Cheap check for the common duplicate; the primary key below still decides races.
        if (await db.Set<InboxMessage>().AsNoTracking().AnyAsync(x => x.EventId == eventId, ct)) return false;

        await using var tx = await db.Database.BeginTransactionAsync(ct);

        db.Set<InboxMessage>().Add(new InboxMessage { EventId = eventId, ProcessedAt = DateTimeOffset.UtcNow });
        try
        {
            await db.SaveChangesAsync(ct); // claim first: a concurrent duplicate blocks here, then fails
        }
        catch (DbUpdateException ex) when (ex.IsUniqueViolation())
        {
            db.ChangeTracker.Clear();
            return false;
        }

        await work();
        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        return true;
    }
}
