namespace JorgeCostaMacia.Bus.Kafka.Admin;

/// <summary>A topic that the provisioning map declares, with its partition count (<c>-1</c> = the broker's default).</summary>
/// <param name="Name">The Kafka topic.</param>
/// <param name="Partitions">The partition count, or <c>-1</c> for the broker's default count.</param>
internal sealed record DeclaredTopic(string Name, int Partitions);
