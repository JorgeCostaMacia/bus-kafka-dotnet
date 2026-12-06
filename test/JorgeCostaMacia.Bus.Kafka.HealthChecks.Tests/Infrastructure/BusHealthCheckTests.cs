using JorgeCostaMacia.Bus.Kafka.HealthChecks.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.HealthChecks.Tests.Support;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using BusHealth = JorgeCostaMacia.Bus.Kafka.Infrastructure.BusHealth;

namespace JorgeCostaMacia.Bus.Kafka.HealthChecks.Tests.Infrastructure;

public sealed class BusHealthCheckTests
{
    private readonly BusHealth _health = new BusHealth();
    private readonly BrokerProbeFake _probe = new BrokerProbeFake();

    private static HealthCheckContext Context(
        IHealthCheck check,
        HealthStatus? failureStatus = null
    )
        => new HealthCheckContext()
        {
            Registration = new HealthCheckRegistration("bus-kafka", check, failureStatus, tags: null)
        };

    [Fact]
    public async Task CheckHealthAsync_BrokersReachable_ReportsHealthyWithoutProbing()
    {
        _health.Up();
        BusHealthCheck check = new BusHealthCheck(_health, _probe);

        HealthCheckResult result = await check.CheckHealthAsync(Context(check), TestContext.Current.CancellationToken);

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.Equal("The bus reaches the Kafka brokers.", result.Description);
        Assert.Equal(0, _probe.Calls);
    }

    [Fact]
    public async Task CheckHealthAsync_AllBrokersDownAndNoAnswer_ReportsUnhealthyByDefaultWithTheFlipInstant()
    {
        _health.Up();
        _health.Down();
        BusHealthCheck check = new BusHealthCheck(_health, _probe);

        HealthCheckResult result = await check.CheckHealthAsync(Context(check), TestContext.Current.CancellationToken);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        Assert.Equal("All Kafka brokers are unreachable.", result.Description);
        Assert.Equal(_health.ChangedAt, result.Data["changedAt"]);
        Assert.Equal(1, _probe.Calls);
    }

    [Fact]
    public async Task CheckHealthAsync_TheFirstCheckWithNoAnswer_ProbesAndReportsNotReachedYet()
    {
        // a bus that has proved nothing is not reported healthy: the first check probes, and a probe that gets
        // no answer says that the brokers were never reached, not that they were lost.
        BusHealthCheck check = new BusHealthCheck(_health, _probe);

        HealthCheckResult result = await check.CheckHealthAsync(Context(check), TestContext.Current.CancellationToken);

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        Assert.Equal("The bus has not reached the Kafka brokers yet.", result.Description);
        Assert.Equal(1, _probe.Calls);
    }

    [Fact]
    public async Task CheckHealthAsync_TheFirstCheckWithAnAnswer_ReportsHealthyAndSetsTheTrackerUp()
    {
        _probe.Answers = true;
        BusHealthCheck check = new BusHealthCheck(_health, _probe);

        HealthCheckResult result = await check.CheckHealthAsync(Context(check), TestContext.Current.CancellationToken);

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.True(_health.IsUp);
        Assert.Equal(1, _probe.Calls);
    }

    [Fact]
    public async Task CheckHealthAsync_AllBrokersDown_HonorsTheRegistrationFailureStatus()
    {
        _health.Up();
        _health.Down();
        BusHealthCheck check = new BusHealthCheck(_health, _probe);

        HealthCheckResult result = await check.CheckHealthAsync(
            Context(check, HealthStatus.Degraded),
            TestContext.Current.CancellationToken);

        Assert.Equal(HealthStatus.Degraded, result.Status);
    }

    [Fact]
    public async Task CheckHealthAsync_AllBrokersDownAndABrokerAnswers_ReportsHealthyAndSetsTheTrackerUp()
    {
        // the client sends no signal when the brokers come back: without the probe, a service with no
        // traffic would stay down for good.
        _health.Up();
        _health.Down();
        _probe.Answers = true;
        BusHealthCheck check = new BusHealthCheck(_health, _probe);

        HealthCheckResult result = await check.CheckHealthAsync(Context(check), TestContext.Current.CancellationToken);

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.True(_health.IsUp);
    }
}
