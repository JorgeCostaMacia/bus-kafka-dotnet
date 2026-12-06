using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Support;

/// <summary>
/// In-memory outbound gate capturing every produced message, with an optional failure to fail with —
/// enough surface for the bus and the consumer failure policy. A failure is a faulted task, never a
/// synchronous throw, as the real producer is asynchronous.
/// </summary>
internal sealed class ProducerFake : IProducer
{
    private readonly TaskCompletionSource<Task> _stopping = new TaskCompletionSource<Task>(
        TaskCreationOptions.RunContinuationsAsynchronously);

    public List<(string Topic, Message<Null, byte[]> Message)> Produced { get; }
        = new List<(string Topic, Message<Null, byte[]> Message)>();

    /// <summary>The topic of every produce attempted, the canceled and failed ones included: a canceled produce of
    /// the real client is still delivered.</summary>
    public List<string> Attempted { get; } = new List<string>();

    public Exception? Failure { get; set; }

    /// <summary>How many produces <see cref="Failure"/> fails; the ones after it succeed — a lane that comes
    /// back.</summary>
    public int FailureTimes { get; set; } = int.MaxValue;

    /// <summary>When non-empty, <see cref="Failure"/> only fails these topics — a partial outage (e.g. the retry
    /// lane down, the fault lane healthy).</summary>
    public HashSet<string> FailingTopics { get; } = new HashSet<string>();

    /// <summary>When set, invoked by the first produce — the shutdown-during-a-produce seam. The produce then reports
    /// itself canceled when its token is.</summary>
    public Func<Task>? Stop { get; set; }

    /// <summary>Completes with the stop's task once the first produce invoked <see cref="Stop"/>.</summary>
    public Task<Task> Stopping => _stopping.Task;

    public Task Produce(
        string topic,
        Message<Null, byte[]> message,
        CancellationToken cancellationToken = default
    )
    {
        Attempted.Add(topic);

        if (Stop is not null && !_stopping.Task.IsCompleted)
        {
            _stopping.TrySetResult(Stop());
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled(cancellationToken);
        }

        if (Failure is not null && FailureTimes > 0 && (FailingTopics.Count == 0 || FailingTopics.Contains(topic)))
        {
            FailureTimes--;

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
