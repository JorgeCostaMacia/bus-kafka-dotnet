using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// End-to-end proof that a header with a blank key, which an outside producer can write, does not stop a
/// delivery: the bus skips it when it logs the headers, so a good record reaches its handler and a bad one
/// is parked to <c>{topic}.fault</c>. Before the fix, the logging threw on the blank property name, the
/// consume loop failed, and the record came back on every restart.
/// </summary>
[Trait("Category", "Integration")]
public sealed class BlankHeaderKeyTests : IClassFixture<KafkaFixture>
{
    private const string HandledTopic = "blank-header-key-handled-integration-tests";
    private const string HandledGroupId = "blank-header-key-handled-integration-tests.handler";
    private const string FaultedTopic = "blank-header-key-faulted-integration-tests";
    private const string FaultedGroupId = "blank-header-key-faulted-integration-tests.handler";

    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public BlankHeaderKeyTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A good record with a blank header key reaches its handler.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StartAsync_AGoodRecordWithABlankHeaderKey_ReachesTheHandler()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        TaskCompletionSource<IntegrationCommand> received = new TaskCompletionSource<IntegrationCommand>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        await Broker.CreateTopicsAsync(configuration, new string[] { HandledTopic }, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(received);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<IntegrationCommand>(HandledTopic),
            consumer => consumer.AddCommandHandler<IntegrationCommand, IntegrationCommandHandler>(HandledGroupId));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            byte[] body = JsonSerializer.SerializeToUtf8Bytes(
                new IntegrationCommand("blank-header-key"),
                new JsonSerializerOptions(JsonSerializerDefaults.Web));

            await Produce(configuration, HandledTopic, body, cancellationToken);

            Task completed = await Task.WhenAny(received.Task, Task.Delay(TimeSpan.FromSeconds(60), cancellationToken));
            Assert.True(completed == received.Task, "The command was not delivered to its handler within 60 seconds.");
            Assert.Equal("blank-header-key", (await received.Task).Payload);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>A malformed record with a blank header key is parked to the topic's <c>.fault</c>.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StartAsync_AMalformedRecordWithABlankHeaderKey_ParksItToTheFaultTopic()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        LogCapture logs = new LogCapture();
        string faultTopic = FaultedTopic + ".fault";

        await Broker.CreateTopicsAsync(configuration, new string[] { FaultedTopic, faultTopic }, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.AddProvider(logs);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<FaultCommand>(FaultedTopic),
            consumer => consumer.AddCommandHandler<FaultCommand, FaultCommandHandler>(FaultedGroupId));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            await Produce(configuration, FaultedTopic, Encoding.UTF8.GetBytes("not json {"), cancellationToken);

            ConsumeResult<Ignore, byte[]>? parked = await Broker.WaitForParkedAsync(
                configuration,
                faultTopic,
                TimeSpan.FromSeconds(120),
                logs,
                cancellationToken);

            Assert.True(parked is not null, $"Nothing was parked to '{faultTopic}' within 120 seconds.");
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>Produces a raw record with a blank header key next to a normal one, straight to the topic.</summary>
    /// <param name="configuration">The configuration with the broker address.</param>
    /// <param name="topic">The topic.</param>
    /// <param name="body">The record's body.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    private static async Task Produce(
        IConfiguration configuration,
        string topic,
        byte[] body,
        CancellationToken cancellationToken
    )
    {
        Headers headers = new Headers();
        headers.Add(string.Empty, Encoding.UTF8.GetBytes("blank"));
        headers.Add("source", Encoding.UTF8.GetBytes("outside-producer"));

        using IProducer<Null, byte[]> producer = Broker.Producer(configuration);

        await producer.ProduceAsync(topic, new Message<Null, byte[]> { Value = body, Headers = headers }, cancellationToken);
        producer.Flush(cancellationToken);
    }
}
