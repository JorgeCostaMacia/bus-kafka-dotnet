using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>The <see cref="ITopicRepository"/> over a Confluent.Kafka admin client.</summary>
internal sealed class TopicRepository : ITopicRepository
{
    // The window of each admin round-trip, so a run against a broker that does not answer ends with an error
    // instead of waiting for the client's own, longer, timeouts.
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(30);

    private readonly IAdminClient _adminClient;

    /// <summary>Builds the admin client.</summary>
    /// <param name="adminClientConfig">The connection of the admin user.</param>
    public TopicRepository(AdminClientConfig adminClientConfig)
    {
        _adminClient = new AdminClientBuilder(adminClientConfig).Build();
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<Topic>> Topics(CancellationToken cancellationToken)
    {
        // the cluster metadata lists every topic that the user can describe, with its partitions.
        Metadata metadata = _adminClient.GetMetadata(_timeout);

        IReadOnlyList<Topic> topics = metadata.Topics
            .Where(topic => !topic.Error.IsError)
            .Select(topic => new Topic(topic.Topic, topic.Partitions.Count))
            .ToList();

        return Task.FromResult(topics);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<CreateTopicReport>> Create(
        IReadOnlyList<Topic> topics,
        CancellationToken cancellationToken
    )
    {
        List<TopicSpecification> specifications = topics
            .Select(topic => new TopicSpecification()
            {
                Name = topic.Name,
                NumPartitions = topic.Partitions,
                // the replication factor is always the broker's default.
                ReplicationFactor = -1
            })
            .ToList();

        try
        {
            await _adminClient.CreateTopicsAsync(
                specifications,
                new CreateTopicsOptions() { RequestTimeout = _timeout, OperationTimeout = _timeout });

            return topics
                .Select(topic => new CreateTopicReport() { Topic = topic.Name, Error = new Error(ErrorCode.NoError) })
                .ToList();
        }
        catch (CreateTopicsException exception)
        {
            // the exception carries one report per topic of the batch, the created ones included.
            return exception.Results;
        }
    }

    /// <inheritdoc />
    public void Dispose() => _adminClient.Dispose();
}
