using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands;
using JorgeCostaMacia.Bus.Kafka.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.IntegrationTests;

/// <summary>
/// End-to-end proof that a consumer with <c>EnableAutoOffsetStore</c> on handles its deliveries without a false
/// store failure: the real client stores each offset itself and rejects an explicit store with
/// <c>Local_InvalidArg</c>, so the bus must skip its own store. The deliveries are handled one at a time, so
/// once the second one reaches the handler the store of the first one has already run.
/// </summary>
[Trait("Category", "Integration")]
public sealed class AutoOffsetStoreTests : IClassFixture<KafkaFixture>
{
    private const string Topic = "auto-offset-store-integration-tests";
    private const string GroupId = "auto-offset-store-integration-tests.handler";

    private readonly KafkaFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running Kafka container.</param>
    public AutoOffsetStoreTests(KafkaFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>With the automatic offset store on, the deliveries are handled and no store failure is logged.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StartAsync_WithTheAutomaticOffsetStore_HandlesTheDeliveriesWithoutAStoreFailure()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = new ConfigurationBuilder()
            .AddConfiguration(_fixture.BuildConfiguration())
            .AddInMemoryCollection(new Dictionary<string, string?>()
            {
                ["Bus:Consumer:EnableAutoOffsetStore"] = "true"
            })
            .Build();
        LogCapture logs = new LogCapture();
        AutoOffsetStoreProbe probe = new AutoOffsetStoreProbe(2);

        await Broker.CreateTopicsAsync(configuration, new string[] { Topic }, cancellationToken);

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.AddProvider(logs);
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<IntegrationCommand>(Topic),
            consumer => consumer.AddCommandHandler<IntegrationCommand, AutoOffsetStoreHandler>(GroupId));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();
                await bus.Send(new IntegrationCommand("first"), cancellationToken);
                await bus.Send(new IntegrationCommand("second"), cancellationToken);
            }

            Task completed = await Task.WhenAny(probe.Handled, Task.Delay(TimeSpan.FromSeconds(60), cancellationToken));
            Assert.True(completed == probe.Handled, "The commands were not handled within 60 seconds.");
            Assert.DoesNotContain("StoreFailed", logs.Messages);
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>Counts the handled deliveries down to zero.</summary>
    public sealed class AutoOffsetStoreProbe
    {
        private readonly TaskCompletionSource _handled = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously);
        private int _remaining;

        /// <summary>Creates the probe for a number of deliveries.</summary>
        /// <param name="expected">How many deliveries the test waits for.</param>
        public AutoOffsetStoreProbe(int expected)
        {
            _remaining = expected;
        }

        /// <summary>Completes once every expected delivery was handled.</summary>
        public Task Handled => _handled.Task;

        /// <summary>Records one handled delivery.</summary>
        public void Record()
        {
            if (Interlocked.Decrement(ref _remaining) == 0)
            {
                _handled.TrySetResult();
            }
        }
    }

    /// <summary>The handler: it records each delivery on the probe.</summary>
    public sealed class AutoOffsetStoreHandler : CommandHandler<IntegrationCommand>
    {
        private readonly AutoOffsetStoreProbe _probe;

        /// <summary>Takes the probe the test waits on.</summary>
        /// <param name="probe">The probe.</param>
        public AutoOffsetStoreHandler(AutoOffsetStoreProbe probe)
        {
            _probe = probe;
        }

        /// <summary>Records the delivery.</summary>
        /// <param name="context">The delivery's context.</param>
        /// <param name="cancellationToken">A token to cancel the operation.</param>
        public override Task Handle(
            CommandContext<IntegrationCommand> context,
            CancellationToken cancellationToken = default
        )
        {
            _probe.Record();

            return Task.CompletedTask;
        }
    }
}
