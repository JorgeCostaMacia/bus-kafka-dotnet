using System.Text;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// The rewind on the real client: a delivery that no lane can take is not stored, the worker seeks back to it
/// and consumes it again after a backoff. The trigger is a <c>.fault</c> topic capped to a tiny
/// <c>max.message.bytes</c>, so the broker rejects the park; once the cap is raised, the next consume of the same
/// delivery parks it.
/// </summary>
[Trait("Category", "Integration")]
public sealed class RewindTests : IClassFixture<KafkaFixture>
{
    private const string Topic = "rewind-integration-tests";
    private const string GroupId = "rewind-integration-tests.handler";
    private const string FaultTopic = Topic + ".fault";
    private const string ErrorGroupIdHeader = "jcm-error-group-id";

    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public RewindTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A park that the broker rejects rewinds the delivery, and the same delivery is parked once the lane
    /// takes it.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StartAsync_AFaultLaneThatRejectsThePark_RewindsUntilTheLaneTakesIt()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        LogCapture logs = new LogCapture();

        await Broker.CreateTopicsAsync(configuration, new string[] { Topic }, cancellationToken);
        await Broker.CreateCappedTopicAsync(configuration, FaultTopic, 100, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.AddProvider(logs);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<FaultCommand>(Topic),
            consumer => consumer.AddCommandHandler<FaultCommand, FaultCommandHandler>(GroupId));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using (IProducer<Null, byte[]> producer = Broker.Producer(configuration))
            {
                byte[] malformed = Encoding.UTF8.GetBytes("this-is-not-the-json-of-a-command");

                await producer.ProduceAsync(Topic, new Message<Null, byte[]> { Value = malformed }, cancellationToken);
                producer.Flush(cancellationToken);
            }

            // two rejected parks: the second one proves that the delivery was consumed again.
            await WaitUntilAsync(
                () => logs.Messages.Count(message => message == "FaultParkFailed") >= 2,
                TimeSpan.FromSeconds(120),
                cancellationToken);

            await Broker.SetMaxMessageBytesAsync(configuration, FaultTopic, 1_000_000, cancellationToken);

            // a new capture: the rejected parks above are expected, they must not stop this wait.
            ConsumeResult<Ignore, byte[]>? parked = await Broker.WaitForParkedAsync(
                configuration,
                FaultTopic,
                TimeSpan.FromSeconds(120),
                new LogCapture(),
                cancellationToken);

            Assert.True(parked is not null, $"Nothing was parked to '{FaultTopic}' within 120 seconds.");
            Assert.Equal(GroupId, Broker.Header(parked, ErrorGroupIdHeader));
            Assert.DoesNotContain("SeekFailed", logs.Messages);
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
    private static async Task WaitUntilAsync(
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
                throw new TimeoutException("The park was not rejected twice in time.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), cancellationToken);
        }
    }
}
