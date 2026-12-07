using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Serilog.Context;
using Serilog.Core;
using Serilog.Core.Enrichers;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// The provisioning run's logging, as the transport's <c>BusLogger</c>: each event is a fixed, groupable message,
/// and its data travels as Serilog <see cref="LogContext"/> properties, which the program's logger enriches
/// <c>FromLogContext</c>. The program passes the logger, so it decides where the events go.
/// </summary>
internal static class AdminLogger
{
    /// <summary>Logs a topic that the run created, with the count and the replication factor that the broker gave
    /// it, or with the declared count when a read after the creation did not find it yet.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="partitions">The partition count, or <see langword="null"/> when it is not known: the topic was
    /// declared with the broker's default count and the read did not find it yet.</param>
    /// <param name="replicationFactor">The replication factor, or <see langword="null"/> when it is not known.</param>
    public static void TopicCreated(
        ILogger logger,
        string topic,
        int? partitions,
        int? replicationFactor
    )
    {
        using (Push(Topic(topic, partitions, replicationFactor)))
        {
            logger.LogInformation("TopicCreated");
        }
    }

    /// <summary>Logs a declared topic that exists, left as it is.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="partitions">The topic's partition count, or <see langword="null"/> when another run created it
    /// between the read and the create.</param>
    /// <param name="replicationFactor">The topic's replication factor, or <see langword="null"/> when it is not
    /// known.</param>
    public static void TopicExists(
        ILogger logger,
        string topic,
        int? partitions,
        int? replicationFactor
    )
    {
        using (Push(Topic(topic, partitions, replicationFactor)))
        {
            logger.LogInformation("TopicExists");
        }
    }

    /// <summary>Logs a topic that exists with another partition count than the declared one. The topic keeps its
    /// count: Kafka only adds partitions, and adding them moves keys to other partitions, so that stays a person's
    /// decision.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="partitions">The topic's partition count.</param>
    /// <param name="replicationFactor">The topic's replication factor.</param>
    /// <param name="declaredPartitions">The declared partition count.</param>
    public static void TopicPartitionsDiffer(
        ILogger logger,
        string topic,
        int partitions,
        int replicationFactor,
        int declaredPartitions
    )
    {
        List<ILogEventEnricher> properties = Topic(topic, partitions, replicationFactor);
        properties.Add(new PropertyEnricher("DeclaredPartitions", declaredPartitions));

        using (Push(properties))
        {
            logger.LogWarning("TopicPartitionsDiffer");
        }
    }

    /// <summary>Logs a topic that keeps one copy of its partitions on a cluster of more brokers: the loss of one
    /// broker loses its messages.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="replicationFactor">The topic's replication factor.</param>
    /// <param name="brokers">The cluster's broker count.</param>
    public static void TopicReplicationLow(
        ILogger logger,
        string topic,
        int replicationFactor,
        int brokers
    )
    {
        using (LogContext.Push(
            new PropertyEnricher("Topic", topic),
            new PropertyEnricher("ReplicationFactor", replicationFactor),
            new PropertyEnricher("Brokers", brokers)))
        {
            logger.LogWarning("TopicReplicationLow");
        }
    }

    /// <summary>Logs a topic that the run could not create; the run goes on with the others.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="reason">The broker's or the client's reason.</param>
    public static void TopicFailed(
        ILogger logger,
        string topic,
        string reason
    )
    {
        using (LogContext.Push(new PropertyEnricher("Topic", topic), new PropertyEnricher("Reason", reason)))
        {
            logger.LogError("TopicFailed");
        }
    }

    /// <summary>Logs a failure that ends the run: the configuration, the declarations, the client, the credentials
    /// or the read of the topics.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="reason">What failed.</param>
    public static void ProvisionFailed(
        ILogger logger,
        string reason
    )
    {
        using (LogContext.PushProperty("Reason", reason))
        {
            logger.LogError("ProvisionFailed");
        }
    }

    /// <summary>Logs the counts of a run that reached the broker: a warning when a topic failed.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="created">The topics that the run created.</param>
    /// <param name="existed">The topics that existed.</param>
    /// <param name="failed">The topics that the run could not create.</param>
    public static void ProvisionCompleted(
        ILogger logger,
        int created,
        int existed,
        int failed
    )
    {
        using (LogContext.Push(
            new PropertyEnricher("Created", created),
            new PropertyEnricher("Existed", existed),
            new PropertyEnricher("Failed", failed)))
        {
            logger.Log(failed == 0 ? LogLevel.Information : LogLevel.Warning, "ProvisionCompleted");
        }
    }

    /// <summary>Logs a message of the Kafka client itself at <see cref="LogLevel.Debug"/>, with the client's own
    /// severity in <c>KafkaLevel</c>: the run reports the client's errors through its error handler, so these
    /// messages only help to debug a connection. The client calls it from its own threads, so it does nothing when
    /// the logger does not log <see cref="LogLevel.Debug"/>.</summary>
    /// <param name="logger">The program's logger.</param>
    /// <param name="log">The client's message.</param>
    public static void KafkaLog(
        ILogger logger,
        LogMessage log
    )
    {
        if (!logger.IsEnabled(LogLevel.Debug))
        {
            return;
        }

        using (LogContext.Push(
            new PropertyEnricher("KafkaName", log.Name),
            new PropertyEnricher("KafkaLevel", log.Level),
            new PropertyEnricher("KafkaFacility", log.Facility),
            new PropertyEnricher("KafkaMessage", log.Message)))
        {
            logger.LogDebug("KafkaLog");
        }
    }

    /// <summary>The properties of a topic: its name, and its partition count and replication factor when they are
    /// known.</summary>
    private static List<ILogEventEnricher> Topic(
        string topic,
        int? partitions,
        int? replicationFactor
    )
    {
        List<ILogEventEnricher> properties = new List<ILogEventEnricher>() { new PropertyEnricher("Topic", topic) };

        if (partitions is int partitionCount)
        {
            properties.Add(new PropertyEnricher("Partitions", partitionCount));
        }

        if (replicationFactor is int replication)
        {
            properties.Add(new PropertyEnricher("ReplicationFactor", replication));
        }

        return properties;
    }

    /// <summary>Pushes the properties into the log context.</summary>
    private static IDisposable Push(List<ILogEventEnricher> properties) => LogContext.Push(properties.ToArray());
}
