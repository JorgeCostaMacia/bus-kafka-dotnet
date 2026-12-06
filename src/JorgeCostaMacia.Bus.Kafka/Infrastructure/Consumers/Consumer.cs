using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

/// <summary>
/// The inbound gate over the Kafka client — wraps the built <c>Confluent.Kafka.IConsumer</c> and
/// exposes only what the <see cref="ConsumerWorker{TContext, THandler}"/> loop needs. Built from the
/// ready-made builder (its Kafka settings and logging handlers already wired); one per worker. With
/// <c>EnableAutoOffsetStore</c> on, the client stores each offset itself when it hands the delivery out,
/// and rejects an explicit store: the store is then skipped.
/// </summary>
internal sealed class Consumer : IConsumer
{
    private readonly IConsumer<Ignore, byte[]> _consumer;
    private readonly bool _autoOffsetStore;

    /// <summary>Builds the consumer from its ready-made Kafka builder.</summary>
    /// <param name="builder">The consumer builder, with the Kafka settings and logging handlers already wired.</param>
    /// <param name="autoOffsetStore">Whether the client stores the offsets itself (<c>EnableAutoOffsetStore</c>).</param>
    public Consumer(
        ConsumerBuilder<Ignore, byte[]> builder,
        bool autoOffsetStore
    )
    {
        _consumer = builder.Build();
        _autoOffsetStore = autoOffsetStore;
    }

    /// <inheritdoc />
    public void Subscribe(string topic) => _consumer.Subscribe(topic);

    /// <inheritdoc />
    public ConsumeResult<Ignore, byte[]> Consume(CancellationToken cancellationToken)
        => _consumer.Consume(cancellationToken);

    /// <inheritdoc />
    public void StoreOffset(ConsumeResult<Ignore, byte[]> result)
    {
        // the client already stored it when it handed the delivery out, and it throws Local_InvalidArg on an
        // explicit store: storing again would only log a false failure for every delivery.
        if (_autoOffsetStore)
        {
            return;
        }

        _consumer.StoreOffset(result);
    }

    /// <inheritdoc />
    public void Seek(TopicPartitionOffset offset) => _consumer.Seek(offset);

    /// <inheritdoc />
    public void Close() => _consumer.Close();

    /// <inheritdoc />
    public void Dispose() => _consumer.Dispose();
}
