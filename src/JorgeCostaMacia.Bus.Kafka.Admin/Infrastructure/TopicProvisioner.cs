using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>
/// One provisioning run: collect the declared topics, bind the connection, read the topics that exist, create
/// the missing ones in batches, and write one line per topic and a summary. Returns the exit code.
/// </summary>
internal static class TopicProvisioner
{
    /// <summary>Runs the provisioning.</summary>
    /// <param name="configuration">The configuration that holds the <c>Bus:Admin</c> section.</param>
    /// <param name="dryRun">Whether to report what the run would do, without creating a topic.</param>
    /// <param name="admin">The program's map of the topics to create.</param>
    /// <param name="connect">Builds the broker calls over the admin connection.</param>
    /// <param name="output">Where the lines go.</param>
    /// <param name="cancellationToken">A token to cancel the run.</param>
    /// <returns><c>0</c> when every topic was created or existed; <c>1</c> on any error.</returns>
    public static async Task<int> Provision(
        IConfiguration configuration,
        bool dryRun,
        Action<AdminConfigurator> admin,
        Func<AdminClientConfig, ITopicAdmin> connect,
        TextWriter output,
        CancellationToken cancellationToken
    )
    {
        AdminConfigurator configurator = new AdminConfigurator();
        AdminConfiguration adminConfiguration;

        try
        {
            admin(configurator);
            adminConfiguration = AdminConfiguration.Bind(configuration);
        }
        catch (InvalidOperationException exception)
        {
            await output.WriteLineAsync($"failed: {exception.Message}");

            return 1;
        }

        Counts counts = new Counts();

        if (configurator.Topics.Count > 0)
        {
            using ITopicAdmin topicAdmin = connect(adminConfiguration.AdminClientConfig);

            IReadOnlyDictionary<string, int> existing;

            try
            {
                existing = await topicAdmin.Partitions(cancellationToken);
            }
            catch (KafkaException exception)
            {
                await output.WriteLineAsync($"failed: the broker could not be reached: {exception.Error.Reason}");

                return 1;
            }

            List<DeclaredTopic> missing = await ReportExisting(configurator.Topics, existing, output, counts);

            if (dryRun)
            {
                await ReportWouldCreate(missing, output, counts);
            }
            else
            {
                await Create(topicAdmin, missing, adminConfiguration.ResolvedTopicsBatchSize, output, counts, cancellationToken);
            }
        }

        string created = dryRun ? $"{counts.Created} would be created" : $"{counts.Created} created";
        await output.WriteLineAsync($"{created}, {counts.Existed} existed, {counts.Failed} failed");

        return counts.Failed == 0 ? 0 : 1;
    }

    /// <summary>Writes a line for each declared topic that exists, and returns the ones that do not.</summary>
    private static async Task<List<DeclaredTopic>> ReportExisting(
        IReadOnlyList<DeclaredTopic> declared,
        IReadOnlyDictionary<string, int> existing,
        TextWriter output,
        Counts counts
    )
    {
        List<DeclaredTopic> missing = new List<DeclaredTopic>();

        foreach (DeclaredTopic topic in declared)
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

            await output.WriteLineAsync($"exists {topic.Name} ({Describe(partitions)}{warning})");
        }

        return missing;
    }

    /// <summary>Writes the line of each topic that a real run would create.</summary>
    private static async Task ReportWouldCreate(
        List<DeclaredTopic> missing,
        TextWriter output,
        Counts counts
    )
    {
        foreach (DeclaredTopic topic in missing)
        {
            counts.Created++;

            await output.WriteLineAsync($"would create {topic.Name} ({Describe(topic.Partitions)})");
        }
    }

    /// <summary>Creates the missing topics in batches and writes a line for each.</summary>
    private static async Task Create(
        ITopicAdmin topicAdmin,
        List<DeclaredTopic> missing,
        int batchSize,
        TextWriter output,
        Counts counts,
        CancellationToken cancellationToken
    )
    {
        foreach (DeclaredTopic[] batch in missing.Chunk(batchSize))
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
                reports = await topicAdmin.Create(specifications, cancellationToken);
            }
            catch (KafkaException exception)
            {
                reports = batch
                    .Select(topic => new CreateTopicReport() { Topic = topic.Name, Error = exception.Error })
                    .ToList();
            }

            foreach (DeclaredTopic topic in batch)
            {
                Error error = reports.FirstOrDefault(report => report.Topic == topic.Name)?.Error
                    ?? new Error(ErrorCode.NoError);

                await ReportCreated(topic, error, output, counts);
            }
        }
    }

    /// <summary>Writes the line of one topic of a create request.</summary>
    private static async Task ReportCreated(
        DeclaredTopic topic,
        Error error,
        TextWriter output,
        Counts counts
    )
    {
        if (!error.IsError)
        {
            counts.Created++;
            await output.WriteLineAsync($"created {topic.Name} ({Describe(topic.Partitions)})");
        }
        else if (error.Code == ErrorCode.TopicAlreadyExists)
        {
            // another run created it between the read and the create.
            counts.Existed++;
            await output.WriteLineAsync($"exists {topic.Name}");
        }
        else
        {
            counts.Failed++;
            await output.WriteLineAsync($"failed {topic.Name}: {error.Reason}");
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
