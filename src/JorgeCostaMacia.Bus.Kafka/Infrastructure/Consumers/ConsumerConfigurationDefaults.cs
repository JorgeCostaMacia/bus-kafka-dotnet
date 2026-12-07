using Confluent.Kafka;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

/// <summary>
/// Default Kafka consumer settings a <see cref="ConsumerConfiguration"/> falls back to for
/// values the <c>Bus:Consumer</c> section does not supply.
/// </summary>
public static class ConsumerConfigurationDefaults
{
    /// <summary>Security protocol. Default: <c>SaslSsl</c> — the SASL credentials this configuration requires are only
    /// sent under a SASL protocol (and it matches the producer default).</summary>
    public const SecurityProtocol SecurityProtocol = SecurityProtocol.SaslSsl;

    /// <summary>SASL mechanism. Default: <c>ScramSha512</c>.</summary>
    public const SaslMechanism SaslMechanism = SaslMechanism.ScramSha512;

    /// <summary>
    /// Whether the background thread periodically commits the stored offsets. Default: <c>true</c> —
    /// combined with <see cref="EnableAutoOffsetStore"/> this is the store-offsets pattern: the
    /// consumer stores the offset only after handling, and the commit happens without blocking.
    /// </summary>
    public const bool EnableAutoCommit = true;

    /// <summary>
    /// Whether offsets are stored automatically prior to delivery. Default: <c>false</c> — the
    /// consumer stores the offset explicitly after the message is handled (the store is the ack).
    /// </summary>
    public const bool EnableAutoOffsetStore = false;

    /// <summary>
    /// Interval (ms) at which the background thread commits the stored offsets — bounds the
    /// retry window after a hard crash (throughput × interval). Default: <c>5000</c>.
    /// </summary>
    public const int AutoCommitIntervalMs = 5_000;

    /// <summary>
    /// Whether a subscribe can auto-create a missing topic. Default: <c>false</c>, the client's own default — the
    /// topics are created by <c>JorgeCostaMacia.Bus.Kafka.Admin</c> before the services deploy, and a consumer that
    /// subscribes to a topic that nobody created waits for it instead of creating it with the broker's defaults.
    /// The producer keeps it <c>true</c>, for the <c>.error</c> and <c>.fault</c> topics that are born on the first
    /// park.
    /// </summary>
    public const bool AllowAutoCreateTopics = false;

    /// <summary>
    /// Where to start when no offset is stored (a group's very first start, or expired offsets).
    /// Default: <c>Earliest</c> — the at-least-once bias: a duplicate is absorbed by the idempotent
    /// handling, a silently skipped message is invisible loss; and it matches the RabbitMQ queue
    /// semantics, where everything published since the queue existed waits for its consumer.
    /// </summary>
    public const AutoOffsetReset AutoOffsetReset = AutoOffsetReset.Earliest;

    /// <summary>
    /// Partition assignment strategy. Default: <c>CooperativeSticky</c> — incremental rebalancing:
    /// scaling instances in or out moves only the partitions that must move, instead of the eager
    /// stop-the-world revoke of the whole group.
    /// </summary>
    public const PartitionAssignmentStrategy PartitionAssignmentStrategy
        = PartitionAssignmentStrategy.CooperativeSticky;

    /// <summary>Socket timeout (ms). Default: <c>90000</c>.</summary>
    public const int SocketTimeoutMs = 90_000;

    /// <summary>
    /// Max interval between polls before the consumer is considered failed (ms). Default: <c>300000</c>.
    /// Keep it above the producer's <see cref="Producers.ProducerConfigurationDefaults.MessageTimeoutMs"/>,
    /// so a handler waiting on a slow delivery fails rather than drops the consumer from its group.
    /// </summary>
    public const int MaxPollIntervalMs = 300_000;

    /// <summary>Consumer session timeout (ms). Default: <c>45000</c>.</summary>
    public const int SessionTimeoutMs = 45_000;

    /// <summary>Heartbeat interval (ms). Default: <c>10000</c>.</summary>
    public const int HeartbeatIntervalMs = 10_000;

    /// <summary>Base retry backoff (ms). Default: <c>500</c>.</summary>
    public const int RetryBackoffMs = 500;

    /// <summary>Maximum retry backoff (ms). Default: <c>10000</c>.</summary>
    public const int RetryBackoffMaxMs = 10_000;

    /// <summary>
    /// Messages below which the client fetches again for a partition. Default: <c>500</c>, against librdkafka's
    /// 100000 — a handler is sequential, so the queue only has to hold the next messages ready; 500 keeps a second
    /// or more of handling waiting, a cushion should the broker stall for a moment, and is about the bytes cap's
    /// worth of messages of a couple of KB. The bytes cap, <see cref="QueuedMaxMessagesKbytes"/>, is the one that
    /// bounds memory.
    /// </summary>
    public const int QueuedMinMessages = 500;

    /// <summary>
    /// Kilobytes of prefetched messages the consumer's queue holds at most. Default: <c>1024</c> (1 MB), against
    /// librdkafka's 65536. librdkafka sizes its defaults for one client per process, and here every handler is
    /// its own consumer, so a service hosts hundreds: at 64 MB each, a reload — or a start or a rebalance with a
    /// backlog, when every consumer fills its queue at once — took a worker to several GB, and at 2 MB a few hundred
    /// consumers could still hold close to 1 GB in their queues at such a peak. The cap does not shrink the fetches
    /// (<c>fetch.message.max.bytes</c>, 1 MB per partition, sets those): it may be overshot by one fetch, so a cap
    /// below 1 MB saves little, 1 MB still keeps a batch waiting, and a message larger than it is still delivered.
    /// </summary>
    public const int QueuedMaxMessagesKbytes = 1_024;

    /// <summary>Kafka client identifier. Default: <see cref="Environment.MachineName"/>.</summary>
    public static string ClientId => Environment.MachineName;

    /// <summary>
    /// Static consumer group instance id. Default: <see cref="Environment.MachineName"/> — a restart within the
    /// session timeout keeps the partition assignment with no rebalance; note a static member does not leave the
    /// group on close (eviction is by session timeout). The id must be unique per replica and stable across its
    /// restarts (a container's host name that is set per container and server). Two members with the same id fence
    /// each other: the older one stops with a fatal <c>FencedInstanceId</c>, so a deploy stops the old container
    /// before it starts the new one. An empty <c>GroupInstanceId</c> setting turns static membership off.
    /// </summary>
    public static string GroupInstanceId => Environment.MachineName;

    /// <summary>
    /// Maximum consumers opening their initial broker connection at once at startup. Default: <c>2</c> —
    /// staggers the startup handshakes (see <see cref="Startup.StartupGate"/>) so a service with many consumers
    /// does not connect them all in the same instant. It was 8: a service of about 300 consumers on SCRAM-SHA-512
    /// over TLS then never finished starting — its handshakes ran past librdkafka's 30 s connection setup
    /// timeout and were retried — and started at 2. The cost is only that the last consumers of a large
    /// service join later; a small one does not notice.
    /// </summary>
    public const int StartupMaxConcurrency = 2;
}
