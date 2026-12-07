using System.Collections.Immutable;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// Chaos test for the record-at-a-time failure isolation the ETL relies on: a single batch mixes good
/// records with poison ones (a handler that throws), and the bus must handle <b>every</b> good record
/// while isolating <b>every</b> poison one to <c>{topic}.error</c> — a failing record never stalls nor
/// drops the good records around it ("if one fails, the other 999 still go through"). The good count is
/// awaited through a shared probe; the poison isolation is read back straight from the broker. The test
/// creates the topic and its <c>.error</c> topic before the host starts, and fails at once when the bus
/// logs that it could not park a poison record.
/// </summary>
[Trait("Category", "Integration")]
public sealed class FailureIsolationTests : IClassFixture<KafkaFixture>
{
    private const string Topic = "failure-isolation-integration-tests";
    private const string GroupId = "failure-isolation-integration-tests.handler";
    private const string ErrorTopic = Topic + ".error";
    private const int Good = 100;
    private const int PoisonEvery = 30;

    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public FailureIsolationTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>Every good record in a batch is handled and every poison record is parked, without a failure
    /// stalling the batch.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_ABatchMixingGoodAndPoisonRecords_HandlesEveryGoodOneAndIsolatesThePoisonWithoutStalling()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        IsolationProbe probe = new IsolationProbe();
        LogCapture logs = new LogCapture();
        HashSet<string> poison = new HashSet<string>();

        await Broker.CreateTopicsAsync(configuration, new string[] { Topic, ErrorTopic }, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.AddProvider(logs);
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<IsolationCommand>(Topic),
            // A single 00:00 rung: a poison record fails, is re-produced immediately, fails again, and
            // parks to .error — its retries ride at the tail of the log without blocking the good records.
            consumer => consumer.AddCommandHandler<IsolationCommand, IsolationCommandHandler>(
                GroupId,
                retryIntervals: ImmutableList.Create(TimeSpan.Zero)));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            probe.Expect(Good);

            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();

                // Interleave poison records among the good ones, so a poison sits mid-batch and we prove
                // it neither stalls nor drops the good records that follow it.
                for (int index = 0; index < Good; index++)
                {
                    if (index % PoisonEvery == 0)
                    {
                        string payload = $"poison-{index}";

                        poison.Add(payload);
                        await bus.Send(new IsolationCommand(payload), cancellationToken);
                    }

                    await bus.Send(new IsolationCommand($"good-{index}"), cancellationToken);
                }
            }

            // The invariant: every good record is handled even though poison records fail mid-batch.
            Task completed = await Task.WhenAny(
                probe.AllGoodHandled,
                Task.Delay(TimeSpan.FromSeconds(180), cancellationToken));
            Assert.True(
                completed == probe.AllGoodHandled,
                $"Only {probe.GoodHandled} of {Good} good records were handled within 180 seconds — "
                + "a poison record stalled or dropped the batch.");

            // And every poison record is isolated, not silently lost: each one lands on the error lane.
            IReadOnlyList<ConsumeResult<Ignore, byte[]>> parked = await Broker.WaitForParkedAsync(
                configuration,
                ErrorTopic,
                read => poison.IsSubsetOf(Payloads(read)),
                TimeSpan.FromSeconds(180),
                logs,
                cancellationToken);

            HashSet<string> parkedPayloads = Payloads(parked);
            Assert.True(
                poison.IsSubsetOf(parkedPayloads),
                $"Only {parkedPayloads.Count} of {poison.Count} poison records were parked to '{ErrorTopic}' in 180s.");
            Assert.All(parkedPayloads, payload => Assert.Contains(payload, poison));
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>
    /// The distinct payloads of the parked deliveries. A parked body is the bus's <c>CommandError</c> in
    /// camelCase JSON, with the failed command under <c>message</c>, so the payload is read at
    /// <c>message.payload</c>.
    /// </summary>
    /// <param name="parked">The deliveries read from the error topic.</param>
    /// <returns>The payload of each parked command.</returns>
    private static HashSet<string> Payloads(IReadOnlyList<ConsumeResult<Ignore, byte[]>> parked)
    {
        HashSet<string> payloads = new HashSet<string>();

        foreach (ConsumeResult<Ignore, byte[]> result in parked)
        {
            using JsonDocument body = JsonDocument.Parse(result.Message.Value);

            payloads.Add(body.RootElement.GetProperty("message").GetProperty("payload").GetString()!);
        }

        return payloads;
    }
}
