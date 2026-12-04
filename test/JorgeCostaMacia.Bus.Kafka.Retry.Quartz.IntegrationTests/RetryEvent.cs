using System.Collections.Immutable;
using System.Text.Json.Serialization;
using JorgeCostaMacia.Bus.Kafka.Domain.Events;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.IntegrationTests;

/// <summary>
/// A minimal event for the scheduled-retry test with two subscriber groups: an <see cref="Event"/>
/// carrying a single string payload, published with empty <c>AggregateConsumers</c> so both groups
/// process it. Each group's scheduled retry comes back targeted to that group only. The exact-typed
/// <see cref="JsonConstructor"/> hydrates it on each subscriber's side; the convenience constructor
/// generates the traceability metadata when publishing.
/// </summary>
public sealed record RetryEvent : Event
{
    /// <summary>The payload carried to both subscriber groups, across the original delivery and each retry.</summary>
    public string Payload { get; init; }

    /// <summary>Hydrating constructor used by the serializer on each subscriber's side.</summary>
    /// <param name="aggregateId">The event id.</param>
    /// <param name="aggregateCorrelationId">The correlation id.</param>
    /// <param name="aggregateOccurredAt">The UTC timestamp.</param>
    /// <param name="aggregateConsumers">The target consumers.</param>
    /// <param name="payload">The payload.</param>
    [JsonConstructor]
    public RetryEvent(
        Guid aggregateId,
        Guid aggregateCorrelationId,
        DateTime aggregateOccurredAt,
        ImmutableList<string> aggregateConsumers,
        string payload
    ) : base(aggregateId, aggregateCorrelationId, aggregateOccurredAt, aggregateConsumers)
    {
        Payload = payload;
    }

    /// <summary>Convenience constructor used to publish the event, defaulting the metadata.</summary>
    /// <param name="payload">The payload.</param>
    public RetryEvent(string payload)
        : base(aggregateId: null, aggregateCorrelationId: null, aggregateOccurredAt: null, aggregateConsumers: null)
    {
        Payload = payload;
    }
}
