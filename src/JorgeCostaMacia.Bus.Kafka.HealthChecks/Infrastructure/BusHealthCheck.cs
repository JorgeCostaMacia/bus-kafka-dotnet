using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace JorgeCostaMacia.Bus.Kafka.HealthChecks.Infrastructure;

/// <summary>
/// The health check over the bus's broker-reachability tracker. While the tracker is up it only reads it,
/// with no I/O: the transport feeds it (an <c>AllBrokersDown</c> from any of the bus's Kafka clients sets it
/// down, a broker-acked produce sets it up). While it is not up the check also probes the brokers over the
/// shared producer's connections, since the client sends no signal when they come back: a broker that
/// answers sets the tracker up, so a service with no traffic recovers too. The tracker starts not up, so the
/// first check probes: Healthy only once a broker has answered. Until then, and when every broker is down, it
/// reports the registration's failure status — "not reached yet" before the first answer, "unreachable"
/// after one — with the UTC instant of the last change under <c>changedAt</c> in the result's data. Internal:
/// registered through <see cref="HealthChecksContext.AddKafkaBus"/>, whose factory resolves the internal
/// tracker and probe.
/// </summary>
internal sealed class BusHealthCheck : IHealthCheck
{
    private readonly BusHealth _health;
    private readonly IBrokerProbe _probe;

    /// <summary>Creates the check over the bus's broker-reachability tracker and its broker probe.</summary>
    /// <param name="health">The tracker the transport feeds.</param>
    /// <param name="probe">The probe run while the tracker is not up.</param>
    public BusHealthCheck(
        BusHealth health,
        IBrokerProbe probe
    )
    {
        _health = health;
        _probe = probe;
    }

    /// <inheritdoc />
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default
    )
    {
        if (!_health.IsUp && await _probe.Reaches(cancellationToken))
        {
            _health.Up();
        }

        (bool isUp, bool reached, DateTime changedAt) = _health.Snapshot();

        if (isUp)
        {
            return HealthCheckResult.Healthy("The bus reaches the Kafka brokers.");
        }

        return new HealthCheckResult(
            context.Registration.FailureStatus,
            reached ? "All Kafka brokers are unreachable." : "The bus has not reached the Kafka brokers yet.",
            data: new Dictionary<string, object> { ["changedAt"] = changedAt });
    }
}
