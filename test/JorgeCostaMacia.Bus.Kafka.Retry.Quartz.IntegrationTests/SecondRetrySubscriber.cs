using JorgeCostaMacia.Bus.Kafka.Domain.Events;

namespace JorgeCostaMacia.Bus.Kafka.Retry.Quartz.IntegrationTests;

/// <summary>
/// The second subscriber to <see cref="RetryEvent"/>, on its own consumer group: it fails the first
/// delivery on purpose so the bus's error handler parks a delayed retry for this group through the
/// Quartz-backed <c>IRetryScheduler</c>, and succeeds on the redelivery. It records each invocation on
/// <see cref="RetryFanoutProbe.Second"/>.
/// </summary>
public sealed class SecondRetrySubscriber : EventSubscriber<RetryEvent>
{
    private readonly RetryFanoutProbe _probe;

    /// <summary>Takes the shared probe the subscriber records onto and the test awaits.</summary>
    /// <param name="probe">The invocation signals shared with the test.</param>
    public SecondRetrySubscriber(RetryFanoutProbe probe)
    {
        _probe = probe;
    }

    /// <summary>Fails the first delivery to force a scheduled retry; records and succeeds on the redelivery.</summary>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public override Task Handle(
        EventContext<RetryEvent> context,
        CancellationToken cancellationToken = default
    )
    {
        int attempt = _probe.Second.Record();

        if (attempt == 1)
        {
            throw new InvalidOperationException(
                "Failing the first delivery on purpose so the second group's retry is parked as a delayed Quartz job.");
        }

        return Task.CompletedTask;
    }
}
