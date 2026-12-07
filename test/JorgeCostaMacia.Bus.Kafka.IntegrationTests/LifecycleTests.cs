using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.HealthChecks;
using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// The life of the bus on the real client: the consumer loop on its own thread, the health before any
/// traffic, and the producer after the host is disposed.
/// </summary>
[Trait("Category", "Integration")]
public sealed class LifecycleTests : IClassFixture<KafkaFixture>
{
    private const string Topic = "lifecycle-integration-tests";
    private const string GroupId = "lifecycle-integration-tests.handler";

    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public LifecycleTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>The handler starts on the consumer loop's own thread, named after the topic.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StartAsync_TheConsumerLoop_RunsOnAThreadNamedAfterTheTopic()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        TaskCompletionSource<string?> thread = new TaskCompletionSource<string?>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        await Broker.CreateTopicsAsync(configuration, new string[] { Topic }, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(thread);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<IntegrationCommand>(Topic),
            consumer => consumer.AddCommandHandler<IntegrationCommand, ThreadProbeCommandHandler>(GroupId));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using (IServiceScope scope = host.Services.CreateScope())
            {
                await scope.ServiceProvider.GetRequiredService<IBus>()
                    .Send(new IntegrationCommand("thread"), cancellationToken);
            }

            string? name = await thread.Task.WaitAsync(TimeSpan.FromSeconds(60), cancellationToken);

            Assert.Equal($"kafka-consumer-{Topic}", name);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>Before any traffic the first check probes the broker, and reports healthy when it answers.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task CheckHealthAsync_BeforeAnyTraffic_ProbesTheBrokerAndReportsHealthy()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        using IHost host = Build(_fixture.BuildConfiguration());
        await host.StartAsync(cancellationToken);

        try
        {
            HealthReport report = await host.Services.GetRequiredService<HealthCheckService>()
                .CheckHealthAsync(cancellationToken);

            Assert.Equal(HealthStatus.Healthy, report.Status);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>A broker that never answered is reported as not reached yet, not as healthy.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task CheckHealthAsync_ABrokerThatNeverAnswered_ReportsNotReachedYet()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = new ConfigurationBuilder()
            .AddConfiguration(_fixture.BuildConfiguration())
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Producer:BootstrapServers"] = "127.0.0.1:1"
            })
            .Build();

        using IHost host = Build(configuration);
        await host.StartAsync(cancellationToken);

        try
        {
            HealthReport report = await host.Services.GetRequiredService<HealthCheckService>()
                .CheckHealthAsync(cancellationToken);

            HealthReportEntry entry = Assert.Single(report.Entries).Value;
            Assert.Equal(HealthStatus.Unhealthy, entry.Status);
            Assert.Equal("The bus has not reached the Kafka brokers yet.", entry.Description);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>
    /// After every broker is reported down, the next check probes the real broker and reports healthy again, with no
    /// traffic. The down is the signal of the client's <c>AllBrokersDown</c> callback, given to the tracker here: a
    /// paused broker does not make the client report it in a bounded time.
    /// </summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task CheckHealthAsync_AfterAllBrokersDown_ProbesTheBrokerAndReportsHealthyAgain()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        using IHost host = Build(_fixture.BuildConfiguration());
        await host.StartAsync(cancellationToken);

        try
        {
            HealthCheckService checks = host.Services.GetRequiredService<HealthCheckService>();
            BusHealth health = host.Services.GetRequiredService<BusHealth>();

            Assert.Equal(HealthStatus.Healthy, (await checks.CheckHealthAsync(cancellationToken)).Status);

            health.Down();
            DateTime downAt = health.ChangedAt;
            Assert.False(health.IsUp);

            HealthReport report = await checks.CheckHealthAsync(cancellationToken);

            Assert.Equal(HealthStatus.Healthy, report.Status);
            Assert.True(health.IsUp);
            Assert.True(health.ChangedAt >= downAt);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>After every broker is reported down, a send that the real broker acks sets the tracker up
    /// again.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_AfterAllBrokersDown_ReportsTheBrokersUpAgain()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();

        await Broker.CreateTopicsAsync(configuration, new string[] { Topic }, cancellationToken);

        using IHost host = Build(configuration);
        await host.StartAsync(cancellationToken);

        try
        {
            BusHealth health = host.Services.GetRequiredService<BusHealth>();

            Assert.False(health.IsUp);

            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();

                await bus.Send(new IntegrationCommand("up"), cancellationToken);
                Assert.True(health.IsUp);

                health.Down();
                Assert.False(health.IsUp);

                await bus.Send(new IntegrationCommand("up again"), cancellationToken);
            }

            Assert.True(health.IsUp);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>A send after the host disposed the producer fails with <see cref="ObjectDisposedException"/>, and
    /// the process goes on.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_AfterTheHostIsDisposed_ThrowsObjectDisposed()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IHost host = Build(_fixture.BuildConfiguration());
        IBus bus;

        await host.StartAsync(cancellationToken);

        using (IServiceScope scope = host.Services.CreateScope())
        {
            bus = scope.ServiceProvider.GetRequiredService<IBus>();
            await bus.Send(new IntegrationCommand("before"), cancellationToken);
        }

        await host.StopAsync(cancellationToken);
        host.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => bus.Send(new IntegrationCommand("after"), cancellationToken));
    }

    /// <summary>A send-only host with the bus health check.</summary>
    /// <param name="configuration">The bus configuration.</param>
    /// <returns>The host, not started.</returns>
    private static IHost Build(IConfiguration configuration)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddBusContext(configuration, producer => producer.AddCommand<IntegrationCommand>(Topic));
        builder.Services.AddHealthChecks().AddKafkaBus();

        return builder.Build();
    }
}
