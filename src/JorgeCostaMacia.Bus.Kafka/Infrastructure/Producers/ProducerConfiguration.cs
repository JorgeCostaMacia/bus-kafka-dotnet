using System.Text;
using Confluent.Kafka;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;

/// <summary>
/// The global producer configuration, bound from the <c>Bus:Producer</c> section: the connection plus
/// the tuning overrides this bus supports (a curated surface, not every client knob). Unset values
/// fall back to <see cref="ProducerConfigurationDefaults"/> when composing the <see cref="ProducerConfig"/>.
/// </summary>
public sealed record ProducerConfiguration
{
    /// <summary>Comma-separated list of Kafka brokers. Required.</summary>
    public required string BootstrapServers { get; init; }

    /// <summary>SASL username. Required.</summary>
    public required string SaslUsername { get; init; }

    /// <summary>SASL password. Required.</summary>
    public required string SaslPassword { get; init; }

    /// <summary>Security protocol, or <see langword="null"/> for the default.</summary>
    public SecurityProtocol? SecurityProtocol { get; init; }

    /// <summary>SASL mechanism, or <see langword="null"/> for the default.</summary>
    public SaslMechanism? SaslMechanism { get; init; }

    /// <summary>Acknowledgment level, or <see langword="null"/> for the default.</summary>
    public Acks? Acks { get; init; }

    /// <summary>Auto-create topics, or <see langword="null"/> for the default.</summary>
    public bool? AllowAutoCreateTopics { get; init; }

    /// <summary>Idempotent delivery, or <see langword="null"/> for the default.</summary>
    public bool? EnableIdempotence { get; init; }

    /// <summary>Compression, or <see langword="null"/> for the default.</summary>
    public CompressionType? CompressionType { get; init; }

    /// <summary>Delivery timeout (ms), or <see langword="null"/> for the default.</summary>
    public int? MessageTimeoutMs { get; init; }

    /// <summary>Linger (ms), or <see langword="null"/> for the default.</summary>
    public double? LingerMs { get; init; }

    /// <summary>Messages per batch, or <see langword="null"/> for the default.</summary>
    public int? BatchNumMessages { get; init; }

    /// <summary>Batch size (bytes), or <see langword="null"/> for the default.</summary>
    public int? BatchSize { get; init; }

    /// <summary>Maximum size (bytes) of a single message, or <see langword="null"/> for the default.</summary>
    public int? MessageMaxBytes { get; init; }

    /// <summary>Max send retries, or <see langword="null"/> for the default.</summary>
    public int? MessageSendMaxRetries { get; init; }

    /// <summary>Retry backoff (ms), or <see langword="null"/> for the default.</summary>
    public int? RetryBackoffMs { get; init; }

    /// <summary>Max retry backoff (ms), or <see langword="null"/> for the default.</summary>
    public int? RetryBackoffMaxMs { get; init; }

    /// <summary>Client id, or <see langword="null"/> for the default (machine name).</summary>
    public string? ClientId { get; init; }

    /// <summary>Maximum messages in the producer's local queue — a full queue throws <c>Local_QueueFull</c> (the
    /// client's back-pressure signal) — or <see langword="null"/> for the client default (100000).</summary>
    public int? QueueBufferingMaxMessages { get; init; }

    /// <summary>Maximum kbytes in the producer's local queue (takes priority over the message count), or
    /// <see langword="null"/> for the client default (1048576).</summary>
    public int? QueueBufferingMaxKbytes { get; init; }

    /// <summary>Delivery report fields to marshal back (e.g. <c>none</c> when only the error is checked), or
    /// <see langword="null"/> for the default (<see cref="ProducerConfigurationDefaults.DeliveryReportFields"/> —
    /// <c>all</c>; the client rejects null, so the default is set explicitly).</summary>
    public string? DeliveryReportFields { get; init; }

    /// <summary>Interval (ms) between statistics emissions (logged at Debug under the Kafka category), or
    /// <see langword="null"/> for none.</summary>
    public int? StatisticsIntervalMs { get; init; }

    /// <summary>librdkafka debug contexts (comma-separated, e.g. <c>broker,topic,msg</c>), or <see langword="null"/>
    /// for none.</summary>
    public string? Debug { get; init; }

    /// <summary>Whether broker disconnects are logged, or <see langword="null"/> for the client default (true) — the
    /// classic idle-connection noise.</summary>
    public bool? LogConnectionClose { get; init; }

    /// <summary>Whether TCP keepalive is enabled on broker connections, or <see langword="null"/> for the default
    /// (true).</summary>
    public bool? SocketKeepaliveEnable { get; init; }

    /// <summary>The Kafka producer configuration — supplied values, defaults for the rest.</summary>
    public ProducerConfig ProducerConfig => new ProducerConfig()
    {
        BootstrapServers = BootstrapServers,
        SecurityProtocol = SecurityProtocol ?? ProducerConfigurationDefaults.SecurityProtocol,
        SaslMechanism = SaslMechanism ?? ProducerConfigurationDefaults.SaslMechanism,
        SaslUsername = SaslUsername,
        SaslPassword = SaslPassword,
        Acks = Acks ?? ProducerConfigurationDefaults.Acks,
        AllowAutoCreateTopics = AllowAutoCreateTopics ?? ProducerConfigurationDefaults.AllowAutoCreateTopics,
        EnableIdempotence = EnableIdempotence ?? ProducerConfigurationDefaults.EnableIdempotence,
        CompressionType = CompressionType ?? ProducerConfigurationDefaults.CompressionType,
        MessageTimeoutMs = MessageTimeoutMs ?? ProducerConfigurationDefaults.MessageTimeoutMs,
        LingerMs = LingerMs ?? ProducerConfigurationDefaults.LingerMs,
        BatchNumMessages = BatchNumMessages ?? ProducerConfigurationDefaults.BatchNumMessages,
        BatchSize = BatchSize ?? ProducerConfigurationDefaults.BatchSize,
        MessageMaxBytes = MessageMaxBytes ?? ProducerConfigurationDefaults.MessageMaxBytes,
        MessageSendMaxRetries = MessageSendMaxRetries ?? ProducerConfigurationDefaults.MessageSendMaxRetries,
        RetryBackoffMs = RetryBackoffMs ?? ProducerConfigurationDefaults.RetryBackoffMs,
        RetryBackoffMaxMs = RetryBackoffMaxMs ?? ProducerConfigurationDefaults.RetryBackoffMaxMs,
        ClientId = ClientId ?? ProducerConfigurationDefaults.ClientId,
        QueueBufferingMaxMessages = QueueBufferingMaxMessages,
        QueueBufferingMaxKbytes = QueueBufferingMaxKbytes,
        DeliveryReportFields = DeliveryReportFields ?? ProducerConfigurationDefaults.DeliveryReportFields,
        StatisticsIntervalMs = StatisticsIntervalMs,
        Debug = Debug,
        LogConnectionClose = LogConnectionClose,
        SocketKeepaliveEnable = SocketKeepaliveEnable ?? ProducerConfigurationDefaults.SocketKeepaliveEnable
    };

    /// <summary>Prints the settings with the SASL password hidden, so that a logged configuration does not leak
    /// it.</summary>
    private bool PrintMembers(StringBuilder builder) => ConfigurationPrinter.Print(this, builder);
}
