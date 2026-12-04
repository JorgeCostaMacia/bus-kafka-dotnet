using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace JorgeCostaMacia.Bus.Kafka.HealthChecks.Infrastructure;

/// <summary>
/// The health check over the bus's broker-reachability tracker. While the tracker is up it only reads it,
/// with no I/O: the transport feeds it (an <c>AllBrokersDown</c> from any of the bus's Kafka clients sets it
/// down, any successful produce or consumed delivery sets it up). While it is down the check also probes
/// the brokers over the shared producer's connections, since the client sends no signal when they come
/// back: a broker that answers sets the tracker up, so a service with no traffic recovers too. Healthy while
/// the brokers are reachable — an untouched bus counts as reachable; when every broker is down it reports
/// the registration's failure status, with the UTC instant of the change under <c>changedAt</c> in the
/// result's data. Internal: registered through <see cref="HealthChecksContext.AddKafkaBus"/>, whose factory
/// resolves the internal tracker and probe.
/// </summary>
internal sealed class BusHealthCheck : IHealthCheck
{
    private readonly BusHealth _health;
    private readonly IBrokerProbe _probe;

    /// <summary>Creates the check over the bus's broker-reachability tracker and its broker probe.</summary>
    /// <param name="health">The tracker the transport feeds.</param>
    /// <param name="probe">The probe run while the tracker is down.</param>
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

        (bool isUp, DateTime changedAt) = _health.Snapshot();

        return isUp
            ? HealthCheckResult.Healthy("The bus reaches the Kafka brokers.")
            : new HealthCheckResult(
                context.Registration.FailureStatus,
                "All Kafka brokers are unreachable.",
                data: new Dictionary<string, object> { ["changedAt"] = changedAt });
    }
}
