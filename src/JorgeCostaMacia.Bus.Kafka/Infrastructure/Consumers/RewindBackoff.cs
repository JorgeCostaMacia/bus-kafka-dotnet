using Confluent.Kafka;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

/// <summary>
/// The backoff of the rewinds, one count per partition: the first rewind of a partition waits
/// <see cref="FirstDelay"/>, each rewind in a row of the same partition doubles it, up to
/// <see cref="_maxDelay"/>, and a store on that partition resets its count. A store on another partition does not:
/// a partition that keeps a delivery nobody can take must not go back to the short wait each time another
/// partition moves on. Used by the loop's thread only, so it is not thread-safe.
/// </summary>
internal sealed class RewindBackoff
{
    /// <summary>The longest wait between two rewinds of the same partition.</summary>
    private static readonly TimeSpan _maxDelay = TimeSpan.FromSeconds(30);

    private readonly Dictionary<TopicPartition, int> _rewinds = new Dictionary<TopicPartition, int>();

    /// <summary>The wait after the first rewind of a partition. Settable for the tests.</summary>
    public TimeSpan FirstDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Counts a rewind of the partition and returns the wait before the next consume.</summary>
    /// <param name="partition">The partition of the rewound delivery.</param>
    /// <returns><see cref="FirstDelay"/> doubled for each earlier rewind in a row of this partition, at most
    /// <see cref="_maxDelay"/>.</returns>
    public TimeSpan Rewound(TopicPartition partition)
    {
        int rewinds = _rewinds.GetValueOrDefault(partition) + 1;

        _rewinds[partition] = rewinds;

        TimeSpan delay = FirstDelay * Math.Pow(2, Math.Min(rewinds - 1, 16));

        return delay < _maxDelay ? delay : _maxDelay;
    }

    /// <summary>Resets the count of the partition: a delivery of it was stored.</summary>
    /// <param name="partition">The partition of the stored delivery.</param>
    public void Stored(TopicPartition partition) => _rewinds.Remove(partition);
}
