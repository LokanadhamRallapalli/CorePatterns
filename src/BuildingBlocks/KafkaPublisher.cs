using Confluent.Kafka;
using Microsoft.Extensions.Configuration;

namespace BuildingBlocks;

/// <summary>Shared, thread-safe producer: acks=all, idempotent, batched and compressed.</summary>
public sealed class KafkaPublisher : IDisposable
{
    private readonly IProducer<string, string> _producer;

    public KafkaPublisher(IConfiguration cfg)
    {
        _producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = cfg["Kafka:BootstrapServers"] ?? "localhost:9092",
            Acks = Acks.All,                       // wait for all in-sync replicas
            EnableIdempotence = true,              // no duplicates or reordering on producer retry
            LingerMs = 10,                         // small wait to build larger batches
            BatchSize = 256 * 1024,
            CompressionType = CompressionType.Lz4
        }).Build();
    }

    public Task PublishAsync(string topic, string key, string json, CancellationToken ct, Headers? headers = null) =>
        _producer.ProduceAsync(topic, new Message<string, string> { Key = key, Value = json, Headers = headers ?? new Headers() }, ct);

    public Task PublishBatchAsync(IEnumerable<(string Topic, string Key, string Json)> messages, CancellationToken ct) =>
        Task.WhenAll(messages.Select(m => PublishAsync(m.Topic, m.Key, m.Json, ct)));

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
