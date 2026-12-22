using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BuildingBlocks;

/// <summary>
/// Resilient consumer base class:
///  - N consumers per process in one group (scale further with replicas, up to the partition count)
///  - offsets are stored only after successful handling, committed periodically (at-least-once)
///  - in-process retry with exponential backoff and jitter
///  - poison or exhausted messages go to "{topic}.dlq" so one bad message never blocks a partition
/// Handlers must be idempotent: use <see cref="Idempotency.ProcessOnceAsync"/>.
/// </summary>
public abstract class KafkaConsumerService : BackgroundService
{
    private const int MaxAttempts = 4;
    private readonly IServiceScopeFactory _scopes;
    private readonly KafkaPublisher _publisher;
    private readonly IConfiguration _cfg;
    private readonly ILogger _log;

    protected KafkaConsumerService(IServiceScopeFactory scopes, KafkaPublisher publisher, IConfiguration cfg, ILogger log)
    {
        _scopes = scopes;
        _publisher = publisher;
        _cfg = cfg;
        _log = log;
    }

    protected abstract string GroupId { get; }
    protected abstract string[] Subscriptions { get; }
    protected abstract Task HandleAsync(IServiceProvider services, string topic, EventEnvelope evt, CancellationToken ct);

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var workers = Math.Max(1, _cfg.GetValue("Kafka:ConsumerParallelism", 2));
        return Task.WhenAll(Enumerable.Range(0, workers).Select(i => Task.Run(() => RunAsync(i, stoppingToken), stoppingToken)));
    }

    private async Task RunAsync(int index, CancellationToken ct)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _cfg["Kafka:BootstrapServers"] ?? "localhost:9092",
            GroupId = GroupId,
            ClientId = $"{GroupId}-{index}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true,            // background commit of STORED offsets only
            EnableAutoOffsetStore = false,      // we store after the handler succeeds
            AutoCommitIntervalMs = 5000,
            SessionTimeoutMs = 15000,           // a crashed consumer's partitions move after 15s (default 45s)
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
        };

        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _log.LogWarning("Kafka ({Group}): {Reason}", GroupId, e.Reason))
            .Build();
        consumer.Subscribe(Subscriptions);
        _log.LogInformation("Consumer {Group}-{Index} subscribed to {Topics}", GroupId, index, string.Join(",", Subscriptions));

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? cr;
                try
                {
                    cr = consumer.Consume(ct);
                }
                catch (ConsumeException ex)
                {
                    _log.LogWarning(ex, "Consume error");
                    await Task.Delay(500, ct);
                    continue;
                }

                if (cr?.Message is null) continue;
                await ProcessAsync(cr, ct);
                consumer.StoreOffset(cr);
            }
        }
        catch (OperationCanceledException)
        {
            // shutting down
        }
        finally
        {
            consumer.Close();
        }
    }

    private async Task ProcessAsync(ConsumeResult<string, string> cr, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var evt = EventEnvelope.Parse(cr.Message.Value);
                using var scope = _scopes.CreateScope();
                await HandleAsync(scope.ServiceProvider, cr.Topic, evt, ct);
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (JsonException ex)
            {
                await DeadLetterAsync(cr, ex, attempt, ct); // poison message: no point retrying
                return;
            }
            catch (Exception ex) when (attempt < MaxAttempts)
            {
                var delayMs = Math.Min(5000, 100 * Math.Pow(2, attempt)) * (0.5 + Random.Shared.NextDouble() / 2);
                _log.LogWarning(ex, "Attempt {Attempt}/{Max} failed for {Topic}[{Partition}]@{Offset}; retrying in {Delay:0}ms",
                    attempt, MaxAttempts, cr.Topic, cr.Partition.Value, cr.Offset.Value, delayMs);
                await Task.Delay(TimeSpan.FromMilliseconds(delayMs), ct);
            }
            catch (Exception ex)
            {
                await DeadLetterAsync(cr, ex, attempt, ct);
                return;
            }
        }
    }

    private async Task DeadLetterAsync(ConsumeResult<string, string> cr, Exception ex, int attempts, CancellationToken ct)
    {
        _log.LogError(ex, "Dead-lettering {Topic}[{Partition}]@{Offset} after {Attempts} attempt(s)",
            cr.Topic, cr.Partition.Value, cr.Offset.Value, attempts);
        var headers = new Headers
        {
            { "error", Encoding.UTF8.GetBytes(ex.Message) },
            { "origin-topic", Encoding.UTF8.GetBytes(cr.Topic) },
            { "consumer-group", Encoding.UTF8.GetBytes(GroupId) },
            { "attempts", BitConverter.GetBytes(attempts) }
        };
        await _publisher.PublishAsync(Topics.Dlq(cr.Topic), cr.Message.Key ?? string.Empty, cr.Message.Value, ct, headers);
    }
}
