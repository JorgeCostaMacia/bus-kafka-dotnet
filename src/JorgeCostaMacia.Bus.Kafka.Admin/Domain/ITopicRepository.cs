using Confluent.Kafka.Admin;

namespace JorgeCostaMacia.Bus.Kafka.Admin.Domain;

/// <summary>
/// The topics of the broker: describe the cluster and the topics that exist, and create a batch. The seam that lets
/// the provisioning run over a broker in memory, as <c>IProducer</c> and <c>IConsumer</c> do for the transport.
/// </summary>
internal interface ITopicRepository : IDisposable
{
    /// <summary>Describes the cluster: how many brokers it has, and the topics that exist.</summary>
    /// <returns>The broker count, and each topic that exists with its partition count and replication factor.</returns>
    /// <exception cref="Confluent.Kafka.KafkaException">The broker could not be reached, or it rejected the
    /// credentials (<c>Local_Authentication</c>).</exception>
    Task<Cluster> Describe();

    /// <summary>Creates a batch of topics, each with its partition count and the broker's default replication factor.</summary>
    /// <param name="topics">The topics to create.</param>
    /// <returns>One report per topic: no error when it was created, else the broker's error.</returns>
    /// <exception cref="Confluent.Kafka.KafkaException">The request failed as a whole.</exception>
    Task<IReadOnlyList<CreateTopicReport>> Create(IReadOnlyList<Topic> topics);
}
