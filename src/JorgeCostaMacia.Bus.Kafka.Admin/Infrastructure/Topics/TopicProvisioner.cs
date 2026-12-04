using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;
using Microsoft.Extensions.Configuration;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>
/// One provisioning run: collect the declared topics, bind the connection, read the topics that exist, create
/// the missing ones in batches, and write one line per topic and a summary. Returns the exit code. Any failure
/// before the read, in the program's map, the configuration or the client, is one <c>failed:</c> line and exit
/// code <c>1</c>, never an unhandled exception.
/// </summary>
internal sealed class TopicProvisioner
{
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
    /// <param name="configuration">The configuration that holds the <c>Bus:Admin</c> section.</param>
    /// <param name="topics">The program's map of the topics to create.</param>
    /// <returns><c>0</c> when every topic was created or existed; <c>1</c> on any error.</returns>
    public async Task<int> Provision(
        IConfiguration configuration,
        Action<TopicConfigurator> topics
    )
    {
        TopicConfigurator configurator = new TopicConfigurator();
        AdminConfiguration adminConfiguration;

        try
        {
            topics(configurator);
            adminConfiguration = AdminConfiguration.Bind(configuration);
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
                IReadOnlyDictionary<string, int> existing;

                try
                {
                    existing = (await repository.Topics())
                        .ToDictionary(topic => topic.Name, topic => topic.Partitions);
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

                List<Topic> missing = await ReportExisting(configurator.Topics, existing, counts);

                await Create(repository, missing, adminConfiguration.ResolvedTopicsBatchSize, counts);
            }
        }

        await _output.WriteLineAsync($"{counts.Created} created, {counts.Existed} existed, {counts.Failed} failed");

        return counts.Failed == 0 ? 0 : 1;
    }

    /// <summary>Writes a line for each declared topic that exists, and returns the ones that do not.</summary>
    private async Task<List<Topic>> ReportExisting(
        IReadOnlyList<Topic> declared,
        IReadOnlyDictionary<string, int> existing,
        Counts counts
    )
    {
        List<Topic> missing = new List<Topic>();

        foreach (Topic topic in declared)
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

    /// <summary>Creates the missing topics in batches and writes a line for each.</summary>
    private async Task Create(
        ITopicRepository repository,
        List<Topic> missing,
        int batchSize,
        Counts counts
    )
    {
        foreach (Topic[] batch in missing.Chunk(batchSize))
        {
            IReadOnlyList<CreateTopicReport> reports;

            try
            {
                reports = await repository.Create(batch);
            }
            catch (KafkaException exception)
            {
                reports = batch
                    .Select(topic => new CreateTopicReport() { Topic = topic.Name, Error = exception.Error })
                    .ToList();
            }

            foreach (Topic topic in batch)
            {
                Error error = reports.FirstOrDefault(report => report.Topic == topic.Name)?.Error
                    ?? new Error(ErrorCode.NoError);

                await ReportCreated(topic, error, counts);
            }
        }
    }

    /// <summary>Writes the line of one topic of a create request.</summary>
    private async Task ReportCreated(
        Topic topic,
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
