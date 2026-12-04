using Confluent.Kafka.Admin;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Domain;

/// <summary>
/// The topics of the broker: read the ones that exist, and create a batch. The seam that lets the provisioning
/// run over a broker in memory, as <c>IProducer</c> and <c>IConsumer</c> do for the transport.
/// </summary>
internal interface ITopicRepository : IDisposable
{
    /// <summary>Reads the topics that the broker has.</summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>Each topic that exists, with its partition count.</returns>
    /// <exception cref="Confluent.Kafka.KafkaException">The broker could not be reached.</exception>
    Task<IReadOnlyList<Topic>> Topics(CancellationToken cancellationToken);

    /// <summary>Creates a batch of topics, each with its partition count and the broker's default replication factor.</summary>
    /// <param name="topics">The topics to create.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>One report per topic: no error when it was created, else the broker's error.</returns>
    /// <exception cref="Confluent.Kafka.KafkaException">The request failed as a whole.</exception>
    Task<IReadOnlyList<CreateTopicReport>> Create(
        IReadOnlyList<Topic> topics,
        CancellationToken cancellationToken
    );
}
