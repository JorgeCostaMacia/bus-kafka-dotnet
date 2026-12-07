using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>
/// One provisioning run: collect the declared topics, bind the connection, describe the cluster, create the missing
/// topics in batches, and log one event per topic and the counts, through the program's logger. Returns the exit
/// code. Any failure, in the program's map, the configuration, the client or a request, is a
/// <c>ProvisionFailed</c> or <c>TopicFailed</c> error and exit code <c>1</c>, never an unhandled exception. Each
/// topic's event carries the replication factor that the broker set; a replication factor of 1 on a cluster of
/// more brokers is a <c>TopicReplicationLow</c> warning, which does not fail the run.
/// </summary>
internal sealed class TopicProvisioner
{
    // How many times the run reads the cluster again to find the topics that it created, and how long it waits
    // between two reads: a new topic reaches the metadata of every broker a moment after its creation.
    private const int CreatedReads = 3;

    private static readonly TimeSpan _createdReadDelay = TimeSpan.FromSeconds(1);

    private readonly Func<AdminClientConfig, ITopicRepository> _connect;
    private readonly ILogger _logger;

    /// <summary>Creates the provisioner.</summary>
    /// <param name="connect">Builds the admin calls over the admin connection.</param>
    /// <param name="logger">The program's logger.</param>
    public TopicProvisioner(
        Func<AdminClientConfig, ITopicRepository> connect,
        ILogger logger
    )
    {
        _connect = connect;
        _logger = logger;
    }

    /// <summary>Runs the provisioning.</summary>
    /// <param name="configuration">The program's configuration, which holds the <c>Bus:Admin</c> section.</param>
    /// <param name="admin">The program's map of the topics to create.</param>
    /// <returns><c>0</c> when every topic was created or existed; <c>1</c> on any error.</returns>
    public async Task<int> Provision(
        IConfiguration configuration,
        Action<AdminConfigurator> admin
    )
    {
        AdminConfigurator configurator;
        AdminConfiguration adminConfiguration;

        try
        {
            configurator = new AdminConfigurator(configuration);
            adminConfiguration = configurator.AdminConfiguration;
            admin(configurator);
        }
        catch (Exception exception)
        {
            AdminLogger.ProvisionFailed(_logger, exception.Message);

            return 1;
        }

        Counts counts = new Counts();

        if (configurator.Topics.Count > 0)
        {
            ITopicRepository repository;

            try
            {
                repository = _connect(adminConfiguration.AdminClientConfig);
            }
            catch (Exception exception)
            {
                AdminLogger.ProvisionFailed(_logger, $"the admin client could not be built: {exception.Message}");

                return 1;
            }

            using (repository)
            {
                Cluster cluster;

                try
                {
                    cluster = await repository.Describe();
                }
                catch (KafkaException exception) when (exception.Error.Code == ErrorCode.Local_Authentication)
                {
                    AdminLogger.ProvisionFailed(
                        _logger,
                        $"the broker rejected the credentials: {exception.Error.Reason}");

                    return 1;
                }
                catch (KafkaException exception)
                {
                    AdminLogger.ProvisionFailed(
                        _logger,
                        $"the broker could not be reached: {exception.Error.Reason}");

                    return 1;
                }
                catch (Exception exception)
                {
                    AdminLogger.ProvisionFailed(_logger, $"the topics could not be read: {exception.Message}");

                    return 1;
                }

                List<Topic> missing = ReportExisting(configurator.Topics, cluster, counts);
                List<Topic> created = await Create(
                    repository,
                    missing,
                    adminConfiguration.ResolvedTopicsBatchSize,
                    counts);

                await ReportCreated(repository, created, cluster);
            }
        }

        AdminLogger.ProvisionCompleted(_logger, counts.Created, counts.Existed, counts.Failed);

        return counts.Failed == 0 ? 0 : 1;
    }

    /// <summary>Logs each declared topic that exists, and returns the ones that do not.</summary>
    private List<Topic> ReportExisting(
        IReadOnlyList<Topic> declared,
        Cluster cluster,
        Counts counts
    )
    {
        List<Topic> missing = new List<Topic>();

        foreach (Topic topic in declared)
        {
            ExistingTopic? existing = cluster.Topics.FirstOrDefault(candidate => candidate.Name == topic.Name);

            if (existing is null)
            {
                missing.Add(topic);

                continue;
            }

            counts.Existed++;

            if (topic.Partitions != -1 && topic.Partitions != existing.Partitions)
            {
                AdminLogger.TopicPartitionsDiffer(
                    _logger,
                    topic.Name,
                    existing.Partitions,
                    existing.ReplicationFactor,
                    topic.Partitions);
            }
            else
            {
                AdminLogger.TopicExists(_logger, topic.Name, existing.Partitions, existing.ReplicationFactor);
            }

            WarnReplication(existing, cluster.Brokers);
        }

        return missing;
    }

    /// <summary>Creates the missing topics in batches, logs each topic that failed or that another run created
    /// first, and returns the ones that this run created.</summary>
    private async Task<List<Topic>> Create(
        ITopicRepository repository,
        List<Topic> missing,
        int batchSize,
        Counts counts
    )
    {
        List<Topic> created = new List<Topic>();

        foreach (Topic[] batch in missing.Chunk(batchSize))
        {
            IReadOnlyList<CreateTopicReport> reports;

            try
            {
                reports = await repository.Create(batch);
            }
            catch (Exception exception)
            {
                Error error = exception is KafkaException kafka
                    ? kafka.Error
                    : new Error(ErrorCode.Local_Fail, exception.Message);

                reports = batch
                    .Select(topic => new CreateTopicReport() { Topic = topic.Name, Error = error })
                    .ToList();
            }

            foreach (Topic topic in batch)
            {
                Error error = reports.FirstOrDefault(report => report.Topic == topic.Name)?.Error
                    ?? new Error(ErrorCode.NoError);

                if (!error.IsError)
                {
                    counts.Created++;
                    created.Add(topic);
                }
                else if (error.Code == ErrorCode.TopicAlreadyExists)
                {
                    // another run created it between the read and the create.
                    counts.Existed++;
                    AdminLogger.TopicExists(_logger, topic.Name, null, null);
                }
                else
                {
                    counts.Failed++;
                    AdminLogger.TopicFailed(_logger, topic.Name, error.Reason);
                }
            }
        }

        return created;
    }

    /// <summary>Reads the cluster again and logs each created topic, with the partition count and the replication
    /// factor that the broker gave it. A topic that the read does not find yet keeps its declared count, with no
    /// replication factor, and with no count when it was declared with the broker's default.</summary>
    private async Task ReportCreated(
        ITopicRepository repository,
        List<Topic> created,
        Cluster before
    )
    {
        if (created.Count == 0)
        {
            return;
        }

        Cluster cluster = await ReadCreated(repository, created) ?? before;

        foreach (Topic topic in created)
        {
            ExistingTopic? existing = cluster.Topics.FirstOrDefault(candidate => candidate.Name == topic.Name);

            if (existing is null)
            {
                AdminLogger.TopicCreated(
                    _logger,
                    topic.Name,
                    topic.Partitions == -1 ? null : topic.Partitions,
                    null);

                continue;
            }

            AdminLogger.TopicCreated(_logger, topic.Name, existing.Partitions, existing.ReplicationFactor);
            WarnReplication(existing, cluster.Brokers);
        }
    }

    /// <summary>Reads the cluster until it lists every created topic, a few times at most. A read that fails is not
    /// an error of the run: the topics were created.</summary>
    /// <returns>The last cluster read, or <see langword="null"/> when every read failed.</returns>
    private static async Task<Cluster?> ReadCreated(
        ITopicRepository repository,
        List<Topic> created
    )
    {
        Cluster? cluster = null;

        for (int read = 0; read < CreatedReads; read++)
        {
            if (read > 0)
            {
                await Task.Delay(_createdReadDelay);
            }

            Cluster current;

            try
            {
                current = await repository.Describe();
            }
            catch (Exception)
            {
                continue;
            }

            cluster = current;

            if (created.All(topic => current.Topics.Any(candidate => candidate.Name == topic.Name)))
            {
                break;
            }
        }

        return cluster;
    }

    /// <summary>Warns when a topic keeps one copy of its partitions on a cluster of more brokers.</summary>
    private void WarnReplication(
        ExistingTopic topic,
        int brokers
    )
    {
        if (topic.ReplicationFactor == 1 && brokers > 1)
        {
            AdminLogger.TopicReplicationLow(_logger, topic.Name, topic.ReplicationFactor, brokers);
        }
    }

    /// <summary>The running counts of the run.</summary>
    private sealed class Counts
    {
        public int Created { get; set; }

        public int Existed { get; set; }

        public int Failed { get; set; }
    }
}
