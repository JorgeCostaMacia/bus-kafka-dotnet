using Confluent.Kafka.Admin;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Infrastructure;

/// <summary>The two broker calls of a provisioning run: read the topics that exist, and create a batch of topics.</summary>
internal interface ITopicAdmin : IDisposable
{
    /// <summary>Reads the topics that the broker has.</summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>Each topic that exists, with its partition count.</returns>
    /// <exception cref="Confluent.Kafka.KafkaException">The broker could not be reached.</exception>
    Task<IReadOnlyDictionary<string, int>> Partitions(CancellationToken cancellationToken);

    /// <summary>Creates a batch of topics.</summary>
    /// <param name="topics">The topics to create.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>One report per topic: no error when it was created, else the broker's error.</returns>
    /// <exception cref="Confluent.Kafka.KafkaException">The request failed as a whole.</exception>
    Task<IReadOnlyList<CreateTopicReport>> Create(
        IReadOnlyList<TopicSpecification> topics,
        CancellationToken cancellationToken
    );
}
