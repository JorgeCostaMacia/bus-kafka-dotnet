using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Support;

/// <summary>
/// In-memory inbound gate driving the consume loop deterministically: it hands out a fixed queue of
/// deliveries and then, once drained, blocks until the loop's token is cancelled (mirroring a real
/// consumer waiting for the next message). <see cref="Drained"/> completes when the loop asks for a
/// message after the queue is empty — which only happens once every fed delivery has been fully
/// processed (consumed, handled and its offset decided), so a test can await it, stop the worker and
/// assert. Records the stored offsets (the acks), the seeks and the close/dispose; a seek hands the
/// delivery at that offset out again on the next consume, as the real client does.
/// </summary>
internal sealed class ConsumerFake : IConsumer
{
    private readonly LinkedList<ConsumeResult<Ignore, byte[]>> _pending;
    private readonly List<ConsumeResult<Ignore, byte[]>> _handedOut = new List<ConsumeResult<Ignore, byte[]>>();
    private readonly TaskCompletionSource _drained = new TaskCompletionSource(
        TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _ended = new TaskCompletionSource(
        TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ManualResetEventSlim _park = new ManualResetEventSlim(false);

    /// <summary>Creates the fake over the deliveries the loop will consume, in order.</summary>
    /// <param name="deliveries">The deliveries handed to the loop, oldest first.</param>
    public ConsumerFake(params ConsumeResult<Ignore, byte[]>[] deliveries)
    {
        _pending = new LinkedList<ConsumeResult<Ignore, byte[]>>(deliveries);
    }

    /// <summary>The offsets stored (acked) by the loop, in order.</summary>
    public List<TopicPartitionOffset> Stored { get; } = new List<TopicPartitionOffset>();

    /// <summary>The offsets the loop sought back to (the rewinds), in order.</summary>
    public List<TopicPartitionOffset> Seeks { get; } = new List<TopicPartitionOffset>();

    /// <summary>The name of the thread of every consume, in order.</summary>
    public List<string?> ConsumeThreads { get; } = new List<string?>();

    /// <summary>When set, invoked on the loop's thread just before a delivery is handed out — the
    /// stop-as-the-delivery-arrives seam.</summary>
    public Action? BeforeHandOut { get; set; }

    /// <summary>When set, thrown ONCE by the next seek — a partition revoked meanwhile.</summary>
    public Exception? SeekFailure { get; set; }

    /// <summary>The topic the loop subscribed to.</summary>
    public string? SubscribedTopic { get; private set; }

    /// <summary>Whether the loop closed the consumer on stop.</summary>
    public bool Closed { get; private set; }

    /// <summary>Whether the loop disposed the consumer on stop.</summary>
    public bool Disposed { get; private set; }

    /// <summary>Completes once every fed delivery has been consumed and fully processed.</summary>
    public Task Drained => _drained.Task;

    /// <summary>Completes once the drained consume returns because the loop's token was canceled.</summary>
    public Task Ended => _ended.Task;

    /// <summary>When set, thrown ONCE by the next consume after the queue drains — the broker-failure seam.</summary>
    public ConsumeException? ConsumeFailure { get; set; }

    /// <summary>When set, thrown ONCE by the FIRST consume, before any delivery — the transient-failure-then-recovery
    /// seam.</summary>
    public ConsumeException? FirstConsumeFailure { get; set; }

    /// <summary>When set, thrown ONCE by the next store — the ack-failure seam.</summary>
    public Exception? StoreFailure { get; set; }

    /// <summary>When set, the drained consume blocks IGNORING the loop's token — the stuck-consumer seam for the
    /// abandoned-stop lane; <see cref="Release"/> unblocks it.</summary>
    public bool Hang { get; set; }

    /// <summary>Unblocks a consume parked by <see cref="Hang"/>, letting the abandoned loop unwind.</summary>
    public void Release() => _park.Set();

    /// <inheritdoc />
    public void Subscribe(string topic)
    {
        if (SubscribeFailure is not null)
        {
            throw SubscribeFailure;
        }

        SubscribedTopic = topic;
    }

    /// <summary>When set, thrown by the subscribe — an invalid topic name.</summary>
    public Exception? SubscribeFailure { get; set; }

    /// <summary>When set, thrown by the close — a close after a fatal error.</summary>
    public Exception? CloseFailure { get; set; }

    /// <inheritdoc />
    public ConsumeResult<Ignore, byte[]> Consume(CancellationToken cancellationToken)
    {
        ConsumeThreads.Add(Thread.CurrentThread.Name);

        if (FirstConsumeFailure is not null)
        {
            ConsumeException failure = FirstConsumeFailure;
            FirstConsumeFailure = null;

            throw failure;
        }

        if (_pending.First is not null)
        {
            ConsumeResult<Ignore, byte[]> next = _pending.First.Value;
            _pending.RemoveFirst();
            _handedOut.Add(next);
            BeforeHandOut?.Invoke();

            return next;
        }

        _drained.TrySetResult();

        if (ConsumeFailure is not null)
        {
            ConsumeException failure = ConsumeFailure;
            ConsumeFailure = null;

            throw failure;
        }

        if (Hang)
        {
            _park.Wait(CancellationToken.None);
        }
        else
        {
            try
            {
                _park.Wait(cancellationToken);
            }
            finally
            {
                _ended.TrySetResult();
            }
        }

        throw new OperationCanceledException(cancellationToken);
    }

    /// <inheritdoc />
    public void StoreOffset(ConsumeResult<Ignore, byte[]> result)
    {
        if (StoreFailure is not null)
        {
            Exception failure = StoreFailure;
            StoreFailure = null;

            throw failure;
        }

        Stored.Add(result.TopicPartitionOffset);
    }

    /// <inheritdoc />
    public void Seek(TopicPartitionOffset offset)
    {
        if (SeekFailure is not null)
        {
            Exception failure = SeekFailure;
            SeekFailure = null;

            throw failure;
        }

        Seeks.Add(offset);
        _pending.AddFirst(_handedOut.Last(delivery => delivery.TopicPartitionOffset == offset));
    }

    /// <inheritdoc />
    public void Close()
    {
        Closed = true;

        if (CloseFailure is not null)
        {
            throw CloseFailure;
        }
    }

    /// <inheritdoc />
    public void Dispose() => Disposed = true;
}
