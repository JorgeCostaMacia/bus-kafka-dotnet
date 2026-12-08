using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// A park record that is larger than the broker accepts (<c>message.max.bytes</c>, 1 MB by default) on the real
/// client: the bus parks it cut to <c>{topic}.error</c>, with a <c>[truncated, N bytes]</c> marker, and the partition
/// moves on. Before the fix the delivery was rewound again and again, because no lane took it. Two triggers: a
/// body near the cap, and a small body whose handler throws an exception with a 2 MB message.
/// </summary>
[Trait("Category", "Integration")]
public sealed class OversizedParkTests : IClassFixture<KafkaFixture>
{
    // The wire contract of the parked error's headers (the bus's internal TransportHeaders, read here as literals).
    private const string ErrorGroupIdHeader = "jcm-error-group-id";

    // A body near the 1 MB cap: the command is accepted, but its error record, which holds it, is not.
    private const int NearCapBodyLength = 1_046_500;

    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public OversizedParkTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A body near the cap is parked with its message cut to text, and the next delivery is handled.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_ABodyNearTheCapToAHandlerThatThrows_ParksItCutAndMovesOn()
    {
        string topic = "oversized-body-integration-tests";

        IReadOnlyList<ConsumeResult<Ignore, byte[]>> parked = await SendAndReadParked<ParkingCommandHandler>(
            topic,
            new string('a', NearCapBodyLength),
            TestContext.Current.CancellationToken);

        using JsonDocument cut = JsonDocument.Parse(parked[0].Message.Value);
        string message = cut.RootElement.GetProperty("message").GetString()!;
        Assert.Matches(@"^\{.*\[truncated, \d+ bytes\]$", message);
        Assert.True(message.Length < 70 * 1024, $"The cut message has {message.Length} characters.");
        Assert.Equal(topic + ".handler", Broker.Header(parked[0], ErrorGroupIdHeader));

        using JsonDocument next = JsonDocument.Parse(parked[1].Message.Value);
        Assert.Equal("next", next.RootElement.GetProperty("message").GetProperty("payload").GetString());
    }

    /// <summary>An exception message larger than the cap is parked cut, the message stays JSON, and the next
    /// delivery is handled.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_AHandlerThatThrowsAHugeException_ParksTheErrorCutAndMovesOn()
    {
        string topic = "oversized-error-integration-tests";

        IReadOnlyList<ConsumeResult<Ignore, byte[]>> parked
            = await SendAndReadParked<OversizedErrorCommandHandler>(
                topic,
                "small",
                TestContext.Current.CancellationToken);

        using JsonDocument cut = JsonDocument.Parse(parked[0].Message.Value);
        Assert.Equal("small", cut.RootElement.GetProperty("message").GetProperty("payload").GetString());
        Assert.EndsWith(
            $"[truncated, {OversizedErrorCommandHandler.MessageLength} bytes]",
            cut.RootElement.GetProperty("error").GetProperty("message").GetString());

        using JsonDocument next = JsonDocument.Parse(parked[1].Message.Value);
        Assert.Equal("next", next.RootElement.GetProperty("message").GetProperty("payload").GetString());
    }

    /// <summary>
    /// Sends a command with <paramref name="payload"/> and then a small one with the payload <c>next</c> to a
    /// handler that always throws, and waits for both on the error topic. The second park shows that the
    /// partition moved on. A park that the bus reports as failed stops the wait at once.
    /// </summary>
    /// <typeparam name="THandler">The handler, which always throws.</typeparam>
    /// <param name="topic">The topic of the test.</param>
    /// <param name="payload">The payload of the first command.</param>
    /// <param name="cancellationToken">The token of the test, which stops the waits when the test times out.</param>
    /// <returns>The two parked records, in order.</returns>
    private async Task<IReadOnlyList<ConsumeResult<Ignore, byte[]>>> SendAndReadParked<THandler>(
        string topic,
        string payload,
        CancellationToken cancellationToken
    )
        where THandler : CommandHandler<ParkingCommand>
    {
        IConfiguration configuration = _fixture.BuildConfiguration();
        LogCapture logs = new LogCapture();
        string errorTopic = topic + ".error";

        await Broker.CreateTopicsAsync(
            configuration,
            new string[] { topic, errorTopic, topic + ".fault" },
            cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        // No console: the handler's exception has a 2 MB message, and one log line that long stalls the CI runner.
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(logs);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<ParkingCommand>(topic),
            consumer => consumer.AddCommandHandler<ParkingCommand, THandler>(topic + ".handler"));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();
                await bus.Send(new ParkingCommand(payload), cancellationToken);
                await bus.Send(new ParkingCommand("next"), cancellationToken);
            }

            IReadOnlyList<ConsumeResult<Ignore, byte[]>> parked = await Broker.WaitForParkedAsync(
                configuration,
                errorTopic,
                read => read.Count >= 2,
                TimeSpan.FromSeconds(120),
                logs,
                cancellationToken);

            Assert.True(parked.Count == 2, $"{parked.Count} of 2 records were parked to '{errorTopic}' in 120s.");
            Assert.Contains("ParkRecordCut", logs.Messages);

            return parked;
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }
}
