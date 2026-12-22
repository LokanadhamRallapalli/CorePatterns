using System.Text.Json;

namespace BuildingBlocks;

/// <summary>Kafka topics. One topic per bounded context for events, one per consumer for commands.</summary>
public static class Topics
{
    public const string Orders = "orders.events";
    public const string Inventory = "inventory.events";
    public const string Payments = "payments.events";
    public const string InventoryCommands = "inventory.commands";
    public const string PaymentCommands = "payments.commands";
    public static string Dlq(string topic) => topic + ".dlq";
}

public static class EventTypes
{
    public const string OrderPlaced = "OrderPlaced";
    public const string OrderCompleted = "OrderCompleted";
    public const string OrderCancelled = "OrderCancelled";
    public const string InventoryReserved = "InventoryReserved";
    public const string InventoryRejected = "InventoryRejected";
    public const string ReleaseInventory = "ReleaseInventory";
    public const string CapturePayment = "CapturePayment";
    public const string VoidPayment = "VoidPayment";
    public const string PaymentCaptured = "PaymentCaptured";
    public const string PaymentFailed = "PaymentFailed";
}

public sealed record OrderLine(string Sku, int Quantity, decimal UnitPrice);

// Facts (past tense) published as events
public sealed record OrderPlaced(Guid OrderId, Guid CustomerId, decimal Total, List<OrderLine> Lines);
public sealed record OrderCompleted(Guid OrderId);
public sealed record OrderCancelled(Guid OrderId, string Reason);
public sealed record InventoryReserved(Guid OrderId);
public sealed record InventoryRejected(Guid OrderId, string Reason);
public sealed record PaymentCaptured(Guid OrderId, string ProviderReference);
public sealed record PaymentFailed(Guid OrderId, string Reason);

// Commands (imperative) sent to exactly one owning service
public sealed record ReleaseInventory(Guid OrderId);
public sealed record CapturePayment(Guid OrderId, decimal Amount);
public sealed record VoidPayment(Guid OrderId);

/// <summary>Standard envelope: every message carries id, type, version, time and correlation.</summary>
public sealed record EventEnvelope(
    Guid EventId,
    string Type,
    int SchemaVersion,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    string PartitionKey,
    JsonElement Payload)
{
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static EventEnvelope Create<T>(string type, string partitionKey, T payload, string? correlationId = null) =>
        new(Guid.NewGuid(), type, 1, DateTimeOffset.UtcNow, correlationId ?? partitionKey, partitionKey,
            JsonSerializer.SerializeToElement(payload, Json));

    public T Read<T>() => Payload.Deserialize<T>(Json)!;
    public string ToJson() => JsonSerializer.Serialize(this, Json);
    public static EventEnvelope Parse(string json) => JsonSerializer.Deserialize<EventEnvelope>(json, Json)!;
}
