namespace JorgeCostaMacia.Bus.Kafka.Admin.Domain;

/// <summary>The cluster as the broker describes it: its broker count and the topics that exist.</summary>
/// <param name="Brokers">How many brokers the cluster has.</param>
/// <param name="Topics">The topics that exist.</param>
internal sealed record Cluster(int Brokers, IReadOnlyList<ExistingTopic> Topics);
