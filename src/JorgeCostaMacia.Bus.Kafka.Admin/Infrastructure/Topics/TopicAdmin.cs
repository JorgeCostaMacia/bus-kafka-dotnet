using Confluent.Kafka;
using Confluent.Kafka.Admin;
using JorgeCostaMacia.Bus.Kafka.Admin.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure.Topics;

/// <summary>The <see cref="ITopicAdmin"/> over a Confluent.Kafka admin client.</summary>
internal sealed class TopicAdmin : ITopicAdmin
{
    // The window of each admin round-trip, so a run against a broker that does not answer ends with an error
    // instead of waiting for the client's own, longer, timeouts.
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(30);

    private readonly IAdminClient _adminClient;

    /// <summary>Builds the admin client.</summary>
    /// <param name="adminClientConfig">The connection of the admin user.</param>
    public TopicAdmin(AdminClientConfig adminClientConfig)
    {
        _adminClient = new AdminClientBuilder(adminClientConfig).Build();
    }

    /// <inheritdoc />
    public Task<IReadOnlyDictionary<string, int>> Topics(CancellationToken cancellationToken)
    {
        // the cluster metadata lists every topic that the user can describe, with its partitions.
        Metadata metadata = _adminClient.GetMetadata(_timeout);

        IReadOnlyDictionary<string, int> topics = metadata.Topics
            .Where(topic => !topic.Error.IsError)
            .ToDictionary(topic => topic.Topic, topic => topic.Partitions.Count);

        return Task.FromResult(topics);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<CreateTopicReport>> Create(
        IReadOnlyList<TopicSpecification> topics,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await _adminClient.CreateTopicsAsync(
                topics,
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
