using System.Diagnostics;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// The stop of the host with a handler in flight, on the real client. Within the grace period the stop drains the
/// delivery: the handler ends, its offset is committed, and the next life of the service does not see it again.
/// When the grace period runs out first, the handler's token is cancelled: the delivery is not committed, and the
/// next life handles it again. Each test runs two hosts in the same consumer group, one after the other.
/// </summary>
[Trait("Category", "Integration")]
public sealed class ShutdownTests : IClassFixture<KafkaFixture>
{
    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public ShutdownTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A handler that ends within the grace period is drained and committed: the next life does not handle
    /// it again.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StopAsync_AHandlerThatEndsWithinTheGracePeriod_DrainsAndCommitsIt()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        string topic = "shutdown-drain-integration-tests";
        ShutdownProbe probe = new ShutdownProbe() { Delay = TimeSpan.FromSeconds(3) };

        TimeSpan stop = await StopDuringTheHandler(topic, probe, TimeSpan.FromSeconds(30), cancellationToken);

        Assert.Equal(1, probe.Count("done one"));
        Assert.True(stop < TimeSpan.FromSeconds(20), $"The stop took {stop.TotalSeconds:F1}s.");

        await RunTheNextLife(topic, probe, cancellationToken);

        Assert.Equal(1, probe.Count("start one"));
    }

    /// <summary>A handler that is still running when the grace period runs out is cancelled and not committed: the
    /// next life handles it again.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StopAsync_AHandlerThatOutlastsTheGracePeriod_CancelsItAndTheNextLifeHandlesItAgain()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        string topic = "shutdown-abort-integration-tests";
        ShutdownProbe probe = new ShutdownProbe() { Delay = TimeSpan.FromSeconds(60) };

        await StopDuringTheHandler(topic, probe, TimeSpan.FromSeconds(3), cancellationToken);

        await WaitUntil(() => probe.Count("canceled one") == 1, TimeSpan.FromSeconds(10), cancellationToken);
        Assert.Equal(0, probe.Count("done one"));

        await RunTheNextLife(topic, probe, cancellationToken);

        Assert.Equal(2, probe.Count("start one"));
        Assert.Equal(1, probe.Count("done one"));
    }

    /// <summary>Starts the first host, sends the command <c>one</c>, and stops the host while its handler
    /// runs.</summary>
    /// <param name="topic">The topic of the test.</param>
    /// <param name="probe">The shared probe.</param>
    /// <param name="grace">The grace period of the stop.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>How long the stop took.</returns>
    private async Task<TimeSpan> StopDuringTheHandler(
        string topic,
        ShutdownProbe probe,
        TimeSpan grace,
        CancellationToken cancellationToken
    )
    {
        IConfiguration configuration = Configuration();

        await Broker.CreateTopicsAsync(configuration, new string[] { topic }, cancellationToken);

        using IHost host = Build(configuration, topic, probe, grace);
        await host.StartAsync(cancellationToken);

        using (IServiceScope scope = host.Services.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<IBus>()
                .Send(new IntegrationCommand("one"), cancellationToken);
        }

        await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(60), cancellationToken);

        Stopwatch stop = Stopwatch.StartNew();
        await host.StopAsync(CancellationToken.None);

        return stop.Elapsed;
    }

    /// <summary>
    /// Starts the next life of the service in the same consumer group with a quick handler, sends the command
    /// <c>next</c> and waits until it is handled. The partition is read in order, so a delivery of <c>one</c> that
    /// was not committed is handled before <c>next</c>.
    /// </summary>
    /// <param name="topic">The topic of the test.</param>
    /// <param name="probe">The shared probe.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    private async Task RunTheNextLife(
        string topic,
        ShutdownProbe probe,
        CancellationToken cancellationToken
    )
    {
        probe.Delay = TimeSpan.Zero;

        using IHost host = Build(Configuration(), topic, probe, TimeSpan.FromSeconds(30));
        await host.StartAsync(cancellationToken);

        try
        {
            using (IServiceScope scope = host.Services.CreateScope())
            {
                await scope.ServiceProvider.GetRequiredService<IBus>()
                    .Send(new IntegrationCommand("next"), cancellationToken);
            }

            // An abandoned stop leaves its consumer in the group: it holds the partition until it leaves the group
            // after max.poll.interval.ms.
            await WaitUntil(() => probe.Count("done next") == 1, TimeSpan.FromSeconds(120), cancellationToken);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>
    /// The bus configuration with short consumer group timeouts. A stop that abandons its loop leaves its consumer
    /// open, and the consumer leaves the group only after <c>max.poll.interval.ms</c> (5 minutes by default) with
    /// no consume. The short values let the next life get the partition in seconds.
    /// </summary>
    /// <returns>The configuration of both hosts.</returns>
    private IConfiguration Configuration()
        => new ConfigurationBuilder()
            .AddConfiguration(_fixture.BuildConfiguration())
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Consumer:SessionTimeoutMs"] = "6000",
                ["Bus:Consumer:HeartbeatIntervalMs"] = "2000",
                ["Bus:Consumer:MaxPollIntervalMs"] = "10000"
            })
            .Build();

    /// <summary>A host with the slow handler and the given grace period.</summary>
    /// <param name="configuration">The bus configuration.</param>
    /// <param name="topic">The topic of the test.</param>
    /// <param name="probe">The shared probe.</param>
    /// <param name="grace">The grace period of the stop.</param>
    /// <returns>The host, not started.</returns>
    private static IHost Build(
        IConfiguration configuration,
        string topic,
        ShutdownProbe probe,
        TimeSpan grace
    )
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(probe);
        builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = grace);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<IntegrationCommand>(topic),
            consumer => consumer.AddCommandHandler<IntegrationCommand, ShutdownCommandHandler>(topic + ".handler"));

        return builder.Build();
    }

    /// <summary>Polls <paramref name="condition"/> until it holds, and fails when the timeout elapses first.</summary>
    /// <param name="condition">The condition awaited.</param>
    /// <param name="timeout">The longest time to wait.</param>
    /// <param name="cancellationToken">A token to cancel the wait.</param>
    private static async Task WaitUntil(
        Func<bool> condition,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        DateTime deadline = DateTime.UtcNow.Add(timeout);

        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"The condition did not hold within {timeout.TotalSeconds}s.");

            await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
        }
    }
}
