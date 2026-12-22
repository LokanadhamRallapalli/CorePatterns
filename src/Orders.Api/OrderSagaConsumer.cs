using BuildingBlocks;
using Microsoft.EntityFrameworkCore;

namespace Orders.Api;

/// <summary>
/// Saga orchestrator: Pending -> InventoryReserved -> Completed, or Cancelled with compensation.
/// State change and outgoing command commit together through the outbox. State guards make
/// late or repeated events harmless.
/// </summary>
public sealed class OrderSagaConsumer(
    IServiceScopeFactory scopes, KafkaPublisher publisher, IConfiguration cfg, ILogger<OrderSagaConsumer> log)
    : KafkaConsumerService(scopes, publisher, cfg, log)
{
    protected override string GroupId => "orders-saga";
    protected override string[] Subscriptions => [Topics.Inventory, Topics.Payments];

    protected override async Task HandleAsync(IServiceProvider services, string topic, EventEnvelope evt, CancellationToken ct)
    {
        var db = services.GetRequiredService<OrdersDb>();
        var id = Guid.Parse(evt.PartitionKey);

        await db.ProcessOnceAsync(evt.EventId, async () =>
        {
            var order = await db.Orders
                .FromSqlInterpolated($"SELECT * FROM \"Orders\" WHERE \"Id\" = {id} FOR UPDATE")
                .SingleOrDefaultAsync(ct) ?? throw new InvalidOperationException($"Order {id} not found");

            switch (evt.Type)
            {
                case EventTypes.InventoryReserved when order.Status == OrderStatus.Pending:
                    order.Status = OrderStatus.InventoryReserved;
                    Send(Topics.PaymentCommands, EventTypes.CapturePayment, new CapturePayment(id, order.Total));
                    break;

                case EventTypes.InventoryRejected when order.Status == OrderStatus.Pending:
                    Cancel(order, evt.Read<InventoryRejected>().Reason);
                    break;

                case EventTypes.PaymentCaptured when order.Status == OrderStatus.InventoryReserved:
                    order.Status = OrderStatus.Completed;
                    Send(Topics.Orders, EventTypes.OrderCompleted, new OrderCompleted(id));
                    break;

                case EventTypes.PaymentFailed when order.Status == OrderStatus.InventoryReserved:
                    Send(Topics.InventoryCommands, EventTypes.ReleaseInventory, new ReleaseInventory(id)); // compensate
                    Cancel(order, evt.Read<PaymentFailed>().Reason);
                    break;

                default:
                    return;
            }
            order.UpdatedAt = DateTimeOffset.UtcNow;
        }, ct);

        void Send<T>(string to, string type, T payload) =>
            db.Publish(to, EventEnvelope.Create(type, evt.PartitionKey, payload, evt.CorrelationId));

        void Cancel(Order order, string reason)
        {
            order.Status = OrderStatus.Cancelled;
            order.CancelReason = reason;
            Send(Topics.Orders, EventTypes.OrderCancelled, new OrderCancelled(id, reason));
        }
    }
}
