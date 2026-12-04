using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>
/// One provisioning run: collect the declared topics, bind the connection, read the topics that exist, create
/// the missing ones in batches, and write one line per topic and a summary. Returns the exit code.
/// </summary>
internal sealed class TopicProvisioner
{
    private readonly Func<AdminClientConfig, ITopicAdmin> _connect;
    private readonly TextWriter _output;

    /// <summary>Builds the worker.</summary>
    /// <param name="connect">Builds the admin calls over the admin connection.</param>
    /// <param name="output">Where the lines go.</param>
    public TopicProvisioner(
        Func<AdminClientConfig, ITopicAdmin> connect,
        TextWriter output
    )
    {
        _connect = connect;
        _output = output;
    }

    /// <summary>Runs the provisioning.</summary>
    /// <param name="configuration">The configuration that holds the <c>Bus:Admin</c> section.</param>
    /// <param name="dryRun">Whether to report what the run would do, without creating a topic.</param>
    /// <param name="topics">The program's map of the topics to create.</param>
    /// <param name="cancellationToken">A token to cancel the run.</param>
    /// <returns><c>0</c> when every topic was created or existed; <c>1</c> on any error.</returns>
    public async Task<int> Provision(
        IConfiguration configuration,
        bool dryRun,
        Action<TopicConfigurator> topics,
        CancellationToken cancellationToken
    )
    {
        TopicConfigurator configurator = new TopicConfigurator();
        AdminConfiguration adminConfiguration;

        try
        {
            topics(configurator);
            adminConfiguration = AdminConfiguration.Bind(configuration);
        }
        catch (InvalidOperationException exception)
        {
            await _output.WriteLineAsync($"failed: {exception.Message}");

            return 1;
        }

        Counts counts = new Counts();

        if (configurator.Topics.Count > 0)
        {
            using ITopicAdmin adminClient = _connect(adminConfiguration.AdminClientConfig);

            IReadOnlyDictionary<string, int> existing;

            try
            {
                existing = await adminClient.Topics(cancellationToken);
            }
            catch (KafkaException exception)
            {
                await _output.WriteLineAsync($"failed: the broker could not be reached: {exception.Error.Reason}");

                return 1;
            }

            List<AdminTopic> missing = await ReportExisting(configurator.Topics, existing, counts);

            if (dryRun)
            {
                await ReportWouldCreate(missing, counts);
            }
            else
            {
                await Create(adminClient, missing, adminConfiguration.ResolvedTopicsBatchSize, counts, cancellationToken);
            }
        }

        string created = dryRun ? $"{counts.Created} would be created" : $"{counts.Created} created";
        await _output.WriteLineAsync($"{created}, {counts.Existed} existed, {counts.Failed} failed");

        return counts.Failed == 0 ? 0 : 1;
    }

    /// <summary>Writes a line for each declared topic that exists, and returns the ones that do not.</summary>
    private async Task<List<AdminTopic>> ReportExisting(
        IReadOnlyList<AdminTopic> declared,
        IReadOnlyDictionary<string, int> existing,
        Counts counts
    )
    {
        List<AdminTopic> missing = new List<AdminTopic>();

        foreach (AdminTopic topic in declared)
        {
            if (!existing.TryGetValue(topic.Name, out int partitions))
            {
                missing.Add(topic);

                continue;
            }

            counts.Existed++;

            // a different count is only a warning: Kafka only adds partitions, and adding them moves keys to
            // other partitions, so that stays a person's decision.
            string warning = topic.Partitions != -1 && topic.Partitions != partitions
                ? $", declared {topic.Partitions}"
                : string.Empty;

            await _output.WriteLineAsync($"exists {topic.Name} ({Describe(partitions)}{warning})");
        }

        return missing;
    }

    /// <summary>Writes the line of each topic that a real run would create.</summary>
    private async Task ReportWouldCreate(
        List<AdminTopic> missing,
        Counts counts
    )
    {
        foreach (AdminTopic topic in missing)
        {
            counts.Created++;

            await _output.WriteLineAsync($"would create {topic.Name} ({Describe(topic.Partitions)})");
        }
    }

    /// <summary>Creates the missing topics in batches and writes a line for each.</summary>
    private async Task Create(
        ITopicAdmin adminClient,
        List<AdminTopic> missing,
        int batchSize,
        Counts counts,
        CancellationToken cancellationToken
    )
    {
        foreach (AdminTopic[] batch in missing.Chunk(batchSize))
        {
            List<TopicSpecification> specifications = batch
                .Select(topic => new TopicSpecification()
                {
                    Name = topic.Name,
                    NumPartitions = topic.Partitions,
                    // the replication factor is always the broker's default.
                    ReplicationFactor = -1
                })
                .ToList();

            IReadOnlyList<CreateTopicReport> reports;

            try
            {
                reports = await adminClient.Create(specifications, cancellationToken);
            }
            catch (KafkaException exception)
            {
                reports = batch
                    .Select(topic => new CreateTopicReport() { Topic = topic.Name, Error = exception.Error })
                    .ToList();
            }

            foreach (AdminTopic topic in batch)
            {
                Error error = reports.FirstOrDefault(report => report.Topic == topic.Name)?.Error
                    ?? new Error(ErrorCode.NoError);

                await ReportCreated(topic, error, counts);
            }
        }
    }

    /// <summary>Writes the line of one topic of a create request.</summary>
    private async Task ReportCreated(
        AdminTopic topic,
        Error error,
        Counts counts
    )
    {
        if (!error.IsError)
        {
            counts.Created++;
            await _output.WriteLineAsync($"created {topic.Name} ({Describe(topic.Partitions)})");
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
