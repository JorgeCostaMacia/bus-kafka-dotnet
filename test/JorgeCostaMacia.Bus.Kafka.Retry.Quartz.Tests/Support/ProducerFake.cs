using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.Tests.Support;

/// <summary>In-memory outbound gate capturing every produced message — the seam the retry job re-produces
/// through.</summary>
internal sealed class ProducerFake : IProducer
{
    public List<(string Topic, Message<Null, byte[]> Message)> Produced { get; }
        = new List<(string Topic, Message<Null, byte[]> Message)>();

    /// <summary>When set, every produce fails with it — the broker-down seam. A faulted task, never a synchronous
    /// throw, as the real producer is asynchronous.</summary>
    public Exception? Failure { get; set; }

    /// <summary>The token of every produce, in order.</summary>
    public List<CancellationToken> Tokens { get; } = new List<CancellationToken>();

    public Task Produce(
        string topic,
        Message<Null, byte[]> message,
        CancellationToken cancellationToken = default
    )
    {
        Tokens.Add(cancellationToken);

        if (Failure is not null)
        {
            return Task.FromException(Failure);
        }

        Produced.Add((topic, message));

        return Task.CompletedTask;
    }

    public Task Produce(
        IEnumerable<KeyValuePair<string, Message<Null, byte[]>>> messages,
        CancellationToken cancellationToken = default
    ) => Task.WhenAll(messages.Select(message => Produce(message.Key, message.Value, cancellationToken)));
}
