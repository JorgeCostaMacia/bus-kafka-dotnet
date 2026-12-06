using JorgeCostaMacia.Bus.Kafka.HealthChecks.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using BusHealth = JorgeCostaMacia.Bus.Kafka.Infrastructure.BusHealth;
using IBrokerProbe = JorgeCostaMacia.Bus.Kafka.Infrastructure.IBrokerProbe;

namespace JorgeCostaMacia.Bus.Kafka.HealthChecks;

/// <summary>
/// The package's registration facade: plugs the bus's health check onto ASP.NET Core's health-check
/// pipeline. The check reports whether the bus reaches the Kafka brokers — call it after
/// <c>AddBusContext</c>, which registers the reachability tracker it reads.
/// </summary>
public static class HealthChecksContext
{
    /// <summary>
    /// Registers the Kafka bus health check: healthy once the bus reaches the brokers (a produce acked,
    /// or a probe of the cluster answered), the failure status before that and once the client reports
    /// every broker down, until a successful produce or a probe flips it back. The bus starts not up, so
    /// the first check probes, for up to 5 seconds. Tag it (typically <c>"ready"</c>) to pick which health
    /// endpoints run it.
    /// </summary>
    /// <param name="builder">The health checks builder.</param>
    /// <param name="name">The health check's name, <c>bus-kafka</c> by default.</param>
    /// <param name="failureStatus">The status reported when the brokers are not reached, or <see langword="null"/> for
    /// <see cref="HealthStatus.Unhealthy"/>.</param>
    /// <param name="tags">The tags the health endpoints filter on (typically <c>"ready"</c> for readiness), or
    /// <see langword="null"/> for none.</param>
    /// <returns>The same builder, to allow method chaining.</returns>
    public static IHealthChecksBuilder AddKafkaBus(
        this IHealthChecksBuilder builder,
        string name = "bus-kafka",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null
    )
        => builder.Add(
            new HealthCheckRegistration(
                name,
                provider => new BusHealthCheck(
                    provider.GetRequiredService<BusHealth>(),
                    provider.GetRequiredService<IBrokerProbe>()),
                failureStatus,
                tags));
}
