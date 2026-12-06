namespace JorgeCostaMacia.Bus.Kafka.Admin.Domain;

/// <summary>A topic that exists on the broker.</summary>
/// <param name="Name">The Kafka topic.</param>
/// <param name="Partitions">The partition count.</param>
/// <param name="ReplicationFactor">How many copies of each partition the cluster keeps — the smallest one when the
/// partitions differ.</param>
internal sealed record ExistingTopic(string Name, int Partitions, int ReplicationFactor);
