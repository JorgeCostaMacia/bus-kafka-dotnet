using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>
/// One provisioning run: collect the declared topics, bind the connection, describe the cluster, create the missing
/// topics in batches, and write one line per topic and a summary. Returns the exit code. Any failure, in the
/// program's map, the configuration, the client or a request, is a <c>failed</c> line and exit code <c>1</c>, never
/// an unhandled exception. Each line names the topic's replication factor, which the broker sets; a replication
/// factor of 1 on a cluster of more brokers is a <c>warning</c> line, which does not fail the run.
/// </summary>
internal sealed class TopicProvisioner
{
    // How many times the run reads the cluster again to find the topics that it created, and how long it waits
    // between two reads: a new topic reaches the metadata of every broker a moment after its creation.
    private const int CreatedReads = 3;

    private static readonly TimeSpan _createdReadDelay = TimeSpan.FromSeconds(1);

    private readonly Func<AdminClientConfig, ITopicRepository> _connect;
    private readonly TextWriter _output;

    /// <summary>Creates the provisioner.</summary>
    /// <param name="connect">Builds the admin calls over the admin connection.</param>
    /// <param name="output">Where the lines go.</param>
    public TopicProvisioner(
        Func<AdminClientConfig, ITopicRepository> connect,
        TextWriter output
    )
    {
        _connect = connect;
        _output = output;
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
            await _output.WriteLineAsync($"failed: {exception.Message}");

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
                await _output.WriteLineAsync($"failed: the admin client could not be built: {exception.Message}");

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
                    await _output.WriteLineAsync($"failed: the broker rejected the credentials: {exception.Error.Reason}");

                    return 1;
                }
                catch (KafkaException exception)
                {
                    await _output.WriteLineAsync($"failed: the broker could not be reached: {exception.Error.Reason}");

                    return 1;
                }
                catch (Exception exception)
                {
                    await _output.WriteLineAsync($"failed: the topics could not be read: {exception.Message}");

                    return 1;
                }

                List<Topic> missing = await ReportExisting(configurator.Topics, cluster, counts);
                List<Topic> created = await Create(
                    repository,
                    missing,
                    adminConfiguration.ResolvedTopicsBatchSize,
                    counts);

                await ReportCreated(repository, created, cluster);
            }
        }

        await _output.WriteLineAsync($"{counts.Created} created, {counts.Existed} existed, {counts.Failed} failed");

        return counts.Failed == 0 ? 0 : 1;
    }

    /// <summary>Writes a line for each declared topic that exists, and returns the ones that do not.</summary>
    private async Task<List<Topic>> ReportExisting(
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

            // a different count is only a warning: Kafka only adds partitions, and adding them moves keys to
            // other partitions, so that stays a person's decision.
            string warning = topic.Partitions != -1 && topic.Partitions != existing.Partitions
                ? $", declared {topic.Partitions}"
                : string.Empty;

            await _output.WriteLineAsync(
                $"exists {topic.Name} ({Describe(existing.Partitions)}, "
                + $"replication {existing.ReplicationFactor}{warning})");
            await WarnReplication(existing, cluster.Brokers);
        }

        return missing;
    }

    /// <summary>Creates the missing topics in batches, writes a line for each topic that failed or that another run
    /// created first, and returns the ones that this run created.</summary>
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
                    await _output.WriteLineAsync($"exists {topic.Name}");
                }
                else
                {
                    counts.Failed++;
                    await _output.WriteLineAsync($"failed {topic.Name}: {error.Reason}");
                }
            }
        }

        return created;
    }

    /// <summary>Reads the cluster again and writes the line of each created topic, with the partition count and the
    /// replication factor that the broker gave it. A topic that the read does not find yet keeps its declared
    /// count, with no replication factor.</summary>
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
                await _output.WriteLineAsync($"created {topic.Name} ({Describe(topic.Partitions)})");

                continue;
            }

            await _output.WriteLineAsync(
                $"created {topic.Name} ({Describe(existing.Partitions)}, replication {existing.ReplicationFactor})");
            await WarnReplication(existing, cluster.Brokers);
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

    /// <summary>Writes a warning when a topic keeps one copy of its partitions on a cluster of more brokers: the loss
    /// of one broker loses its messages.</summary>
    private async Task WarnReplication(
        ExistingTopic topic,
        int brokers
    )
    {
        if (topic.ReplicationFactor == 1 && brokers > 1)
        {
            await _output.WriteLineAsync(
                $"warning {topic.Name}: replication factor 1 on a cluster of {brokers} brokers");
        }
    }

    /// <summary>The partition count as the lines write it.</summary>
    private static string Describe(int partitions) => partitions switch
    {
        -1 => "broker default partitions",
        1 => "1 partition",
        _ => $"{partitions} partitions"
    };

    /// <summary>The running counts of the summary line.</summary>
    private sealed class Counts
    {
        public int Created { get; set; }

        public int Existed { get; set; }

        public int Failed { get; set; }
    }
}
