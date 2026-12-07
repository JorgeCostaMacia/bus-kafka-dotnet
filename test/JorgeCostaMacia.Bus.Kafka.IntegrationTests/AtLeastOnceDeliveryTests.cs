using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// The at-least-once contract of the bus: every send is delivered to the handler at least once. Each command
/// is sent twice with the same payload, and each send is its own message: the bus must neither drop one nor
/// merge two equal sends into one. So every payload is delivered at least twice, and the handler sees one
/// distinct message id per send. Deduplication is not the bus's job: a consumer that needs effectively-once
/// deduplicates by its own key, and this test does not model that.
/// </summary>
[Trait("Category", "Integration")]
public sealed class AtLeastOnceDeliveryTests : IClassFixture<KafkaFixture>
{
    private const string Topic = "at-least-once-integration-tests";
    private const string GroupId = "at-least-once-integration-tests.handler";
    private const int Commands = 50;
    private const int SendsPerCommand = 2;
    private const int Sends = Commands * SendsPerCommand;

    private readonly KafkaFixture _fixture;
    private readonly ITestOutputHelper _output;

    /// <summary>Takes the shared broker fixture and the test output sink.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    /// <param name="output">The sink the delivery counts are written to.</param>
    public AtLeastOnceDeliveryTests(
        KafkaFixture fixture,
        ITestOutputHelper output
    )
    {
        _fixture = fixture;
        _output = output;
    }

    /// <summary>Every send is delivered at least once, also when two sends carry the same payload.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_EveryCommandTwice_DeliversEverySendAtLeastOnce()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        DeliveryProbe probe = new DeliveryProbe();

        // The topic exists before the consumer subscribes, so the test does not depend on how soon the
        // consumer sees a topic that the first send creates.
        await Broker.CreateTopicsAsync(configuration, new string[] { Topic }, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<ChaosCommand>(Topic),
            consumer => consumer.AddCommandHandler<ChaosCommand, DeliveryCommandHandler>(GroupId));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();

                // Two sequences of sends with the same payloads: each send is a separate message.
                for (int round = 0; round < SendsPerCommand; round++)
                {
                    for (int index = 0; index < Commands; index++)
                    {
                        await bus.Send(new ChaosCommand($"command-{index}"), cancellationToken);
                    }
                }
            }

            bool delivered = await WaitUntilAsync(
                () => probe.MessageIds >= Sends,
                TimeSpan.FromSeconds(180),
                cancellationToken);

            Assert.True(
                delivered,
                $"Only {probe.MessageIds} of {Sends} sends were delivered within 180 seconds.");

            for (int index = 0; index < Commands; index++)
            {
                string payload = $"command-{index}";

                Assert.True(
                    probe.Deliveries(payload) >= SendsPerCommand,
                    $"'{payload}' was sent {SendsPerCommand} times but delivered {probe.Deliveries(payload)} times.");
            }

            _output.WriteLine(
                $"Kafka at-least-once: {Sends} sends, {probe.MessageIds} messages, {probe.Received} deliveries.");
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>Polls <paramref name="condition"/> until it holds or the timeout elapses.</summary>
    /// <param name="condition">The condition awaited.</param>
    /// <param name="timeout">The longest time to wait.</param>
    /// <param name="cancellationToken">A token to cancel the wait.</param>
    /// <returns>Whether the condition held before the timeout.</returns>
    private static async Task<bool> WaitUntilAsync(
        Func<bool> condition,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        DateTime deadline = DateTime.UtcNow.Add(timeout);

        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                return false;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken);
        }

        return true;
    }
}
