using System.Collections.Immutable;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Errors;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Faults;
using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers.Commands;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers.Startup;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Consumers.Commands;

public sealed class CommandWorkerTests
{
    private readonly ProducerFake _producer = new ProducerFake();
    private readonly RetrySchedulerFake _scheduler = new RetrySchedulerFake();
    private readonly LifetimeFake _lifetime = new LifetimeFake();
    private readonly BusHealth _health = new BusHealth();
    private readonly RecordingCommandHandler _handler = new RecordingCommandHandler();

    private CommandWorker<TestCommand, RecordingCommandHandler> Worker(
        ConsumerFake consumer,
        ImmutableList<TimeSpan>? intervals = null,
        CommandFaultHandlerBase<TestCommand, RecordingCommandHandler>? faultHandler = null,
        StartupGate? startupGate = null,
        StartupSignal? startupSignal = null
    )
    {
        IServiceProvider provider = new ServiceCollection()
            .AddSingleton(_handler)
            .AddScoped<CommandErrorHandlerBase<TestCommand, RecordingCommandHandler>>(_ =>
                new CommandErrorHandler<TestCommand, RecordingCommandHandler>(
                    _producer,
                    _scheduler,
                    NullLogger.Instance,
                    Deliveries.Topic,
                    Deliveries.GroupId,
                    intervals ?? ImmutableList<TimeSpan>.Empty,
                    ImmutableList<Type>.Empty))
            .AddScoped<CommandFaultHandlerBase<TestCommand, RecordingCommandHandler>>(_ =>
                faultHandler
                    ?? new CommandFaultHandler<TestCommand, RecordingCommandHandler>(
                        _producer,
                        NullLogger.Instance,
                        Deliveries.Topic,
                        Deliveries.GroupId))
            .BuildServiceProvider();

        return new CommandWorker<TestCommand, RecordingCommandHandler>(
            consumer,
            provider.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<CommandWorker<TestCommand, RecordingCommandHandler>>.Instance,
            _lifetime,
            _health,
            startupGate ?? new StartupGate(8),
            startupSignal ?? new StartupSignal(),
            Deliveries.Topic,
            Deliveries.GroupId);
    }

    private async Task Drive(
        CommandWorker<TestCommand, RecordingCommandHandler> worker,
        ConsumerFake consumer
    )
    {
        await worker.StartAsync(TestContext.Current.CancellationToken);
        await consumer.Drained.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await worker.StopAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task StartAsync_HandlerSucceeds_StoresTheOffsetAndProducesNothing()
    {
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer), consumer);

        Assert.Equal("pepe", _handler.Received?.Name);
        Assert.Equal(Deliveries.Topic, consumer.SubscribedTopic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
        Assert.Empty(_producer.Produced);
        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task StartAsync_ADeliveryWhileHealthIsDown_ReportsTheBrokersUp()
    {
        // a delivery in hand proves the brokers are reachable: consuming flips a down tracker back
        // up before the handler runs — its failures are the delivery's problem, not the connection's.
        _health.Down();
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer), consumer);

        Assert.True(_health.IsUp);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsWithNoLadder_ParksToTheErrorTopicAndStores()
    {
        _handler.Failure = new InvalidOperationException("boom");
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.error", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsWithAZeroInterval_RequeuesToTheTopicTailAndStores()
    {
        _handler.Failure = new InvalidOperationException("boom");
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal(Deliveries.Topic, topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsKeyNotFound_TakesTheErrorLaneNotTheFaultLane()
    {
        // a dictionary miss inside USER code is a handling failure (retry ladder), not a malformed delivery
        _handler.Failure = new KeyNotFoundException("user code dictionary miss");
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal(Deliveries.Topic, topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_AMalformedBody_ParksToTheFaultTopicAndStores()
    {
        ConsumerFake consumer = new ConsumerFake(Deliveries.Garbage());

        await Drive(Worker(consumer), consumer);

        Assert.Null(_handler.Received);
        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_ANullBody_ParksToTheFaultTopicAndStores()
    {
        ConsumerFake consumer = new ConsumerFake(Deliveries.NullBody());

        await Drive(Worker(consumer), consumer);

        Assert.Null(_handler.Received);
        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsWithTheErrorLaneDown_EscalatesToTheFaultTopic()
    {
        // the handler fails AND the retry lane's produce fails (partial outage): the error handler
        // reports Unhandled and the worker escalates — the valid message must end parked to .fault.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_Transport),
            new DeliveryResult<Null, byte[]>());
        _producer.FailingTopics.Add(Deliveries.Topic);
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsWithBothLanesDown_LeavesItUnackedAndKeepsConsuming()
    {
        // the handler fails and BOTH parking lanes are down (the retry requeue and the .fault park):
        // the delivery cannot be parked anywhere — it must stay unacked (the Critical log is the
        // recovery signal) and the loop must survive to keep processing the partition.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_Transport),
            new DeliveryResult<Null, byte[]>());
        _producer.FailingTopics.Add(Deliveries.Topic);
        _producer.FailingTopics.Add($"{Deliveries.Topic}.fault");
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        Assert.Equal("second", _handler.Received?.Name);   // the loop survived the first delivery's double failure
        Assert.Empty(consumer.Stored);                     // nothing acked — no delivery was parked
        Assert.Empty(_producer.Produced);                  // and nothing landed on any lane
    }

    [Fact]
    public async Task StartAsync_FaultHandlerThrows_LeavesItUnackedAndKeepsConsuming()
    {
        // the last-resort catch: even the fault handler blowing up must not ack the delivery nor
        // kill the consume loop — the Critical log carries the coordinates for manual recovery.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_Transport),
            new DeliveryResult<Null, byte[]>());
        _producer.FailingTopics.Add(Deliveries.Topic);
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero), new ThrowingCommandFaultHandler()), consumer);

        Assert.Equal("second", _handler.Received?.Name);
        Assert.Empty(consumer.Stored);
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task StartAsync_AFatalConsumeError_StopsTheApplication()
    {
        ConsumerFake consumer = new ConsumerFake()
        {
            ConsumeFailure = new ConsumeException(
                new ConsumeResult<byte[], byte[]>(),
                new Error(ErrorCode.Local_Fatal, "fatal", isFatal: true))
        };

        await Drive(Worker(consumer), consumer);

        Assert.True(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StartAsync_TheSubscribeFails_StopsTheApplication()
    {
        // a consumer that cannot subscribe would stay deaf: it stops the application, as a fatal error does.
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")))
        {
            SubscribeFailure = new KafkaException(ErrorCode.Local_InvalidArg)
        };
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        await Task.Delay(Timeout.Infinite, _lifetime.ApplicationStopping)
            .ContinueWith(_ => { }, TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        Assert.True(_lifetime.StopRequested);
        Assert.Null(_handler.Received);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task StopAsync_TheCloseFails_StillDisposesTheConsumer()
    {
        // a close that throws (after a fatal error, for example) must not fail the host's stop.
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")))
        {
            CloseFailure = new KafkaException(ErrorCode.Local_Fatal)
        };

        await Drive(Worker(consumer), consumer);

        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task StartAsync_ShutdownDuringTheErrorLane_FinishesTheRequeueAndAcksIt()
    {
        // the app shuts down while the error lane requeues a failed delivery: the requeue is not canceled — a
        // canceled produce of the real client is still delivered, so leaving the delivery unacked would retry
        // it twice. The requeue completes, the delivery is acked, and nothing goes to the fault lane.
        _handler.Failure = new InvalidOperationException("boom");
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(
            consumer,
            ImmutableList.Create(TimeSpan.Zero));
        _producer.Stop = () => worker.StopAsync(TestContext.Current.CancellationToken);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        Task stop = await _producer.Stopping.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await stop.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(Deliveries.Topic, Assert.Single(_producer.Produced).Topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
        Assert.True(consumer.Disposed);
        Assert.False(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsOnADeliveryWithAHeaderWithoutAValue_StillRequeuesIt()
    {
        // a foreign header without a value must not break the retry's header copy.
        _handler.Failure = new InvalidOperationException("boom");
        ConsumerFake consumer = new ConsumerFake(Deliveries.NullHeader(new TestCommand("pepe"), "foreign"));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        (string topic, Message<Null, byte[]> message) = Assert.Single(_producer.Produced);
        Assert.Equal(Deliveries.Topic, topic);
        Assert.Null(Assert.Single(message.Headers, header => header.Key == "foreign").GetValueBytes());
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_ATransientConsumeError_BacksOffAndKeepsConsuming()
    {
        // a non-fatal ConsumeException is the client reconnecting on its own: the loop backs off and
        // survives — the delivery consumed after the failure is still handled and acked.
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")))
        {
            FirstConsumeFailure = new ConsumeException(
                new ConsumeResult<byte[], byte[]>(),
                new Error(ErrorCode.Local_Transport))
        };

        await Drive(Worker(consumer), consumer);

        Assert.Equal("pepe", _handler.Received?.Name);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
        Assert.False(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StoppingAsync_BeforeTheStop_EndsTheLoopAtOnce()
    {
        // the host calls StoppingAsync on every service before it stops any one: the loop must end there, so
        // that every consumer stops reading at once and the stops that follow only close the consumers.
        ConsumerFake consumer = new ConsumerFake();
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        await consumer.Drained.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await worker.StoppingAsync(TestContext.Current.CancellationToken);
        await consumer.Ended.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.False(consumer.Closed);

        await worker.StopAsync(TestContext.Current.CancellationToken);

        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task StopAsync_GracePeriodExpired_AbandonsTheLoopWithoutDisposingTheConsumer()
    {
        // the shutdown's grace period runs out while the loop is still blocked: the stop returns
        // without failing the host and without closing or disposing the consumer under the live loop
        // — the session timeout evicts it and the process teardown reclaims it.
        ConsumerFake consumer = new ConsumerFake() { Hang = true };
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        await consumer.Drained.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await worker.StopAsync(new CancellationToken(canceled: true));

        Assert.False(consumer.Closed);
        Assert.False(consumer.Disposed);

        consumer.Release();
    }

    [Fact]
    public async Task StartAsync_StoreFailsOnALostPartition_KeepsConsumingAndAcksTheNext()
    {
        // the partition was reclaimed by another owner between handling and storing: the stale store
        // is swallowed (the new owner redelivers) and the loop keeps consuming its remaining work.
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11))
        {
            StoreFailure = new KafkaException(new Error(ErrorCode.Local_State))
        };

        await Drive(Worker(consumer), consumer);

        Assert.Equal("second", _handler.Received?.Name);
        Assert.Equal(11, Assert.Single(consumer.Stored).Offset.Value);
        Assert.False(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StartAsync_StoreFailsUnexpectedly_KeepsConsumingAndAcksTheNext()
    {
        // an arbitrary store failure leaves the delivery unacked (a restart redelivers it) without
        // tearing anything down: the loop keeps consuming and acking the deliveries that follow.
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11))
        {
            StoreFailure = new InvalidOperationException("store down")
        };

        await Drive(Worker(consumer), consumer);

        Assert.Equal("second", _handler.Received?.Name);
        Assert.Equal(11, Assert.Single(consumer.Stored).Offset.Value);
        Assert.False(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StartAsync_ShutdownDuringAFaultPark_ExitsCleanlyWithoutStoring()
    {
        // the app shuts down while the fault lane is parking a delivery: the cancellation is rethrown
        // for the loop to exit through — no crash, nothing acked, nothing produced — and the stop
        // still closes the consumer gracefully.
        StoppingCommandFaultHandler faultHandler = new StoppingCommandFaultHandler();
        ConsumerFake consumer = new ConsumerFake(Deliveries.Garbage());
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer, faultHandler: faultHandler);
        faultHandler.Stop = () => worker.StopAsync(TestContext.Current.CancellationToken);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        Task stop = await faultHandler.Stopping.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        await stop.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Empty(consumer.Stored);
        Assert.Empty(_producer.Produced);
        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
        Assert.False(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsOnAnEnvelopeWithoutTrace_RelaysToTheFaultTopic()
    {
        // the body parses and the handler runs, but the envelope has no trace headers: the error
        // handler cannot read the retry count and reports Faulted — the delivery must end parked.
        _handler.Failure = new InvalidOperationException("boom");
        ConsumerFake consumer = new ConsumerFake(Deliveries.MissingTrace(new TestCommand("pepe")));

        await Drive(Worker(consumer), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_ATombstone_ParksToTheFaultTopicAndStores()
    {
        ConsumerFake consumer = new ConsumerFake(Deliveries.Tombstone());

        await Drive(Worker(consumer), consumer);

        Assert.Null(_handler.Received);
        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_SeveralDeliveries_HandlesAndStoresEachInOrder()
    {
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("a"), 10),
            Deliveries.Delivery(new TestCommand("b"), 11));

        await Drive(Worker(consumer), consumer);

        Assert.Equal("b", _handler.Received?.Name);
        Assert.Equal(new long[] { 10L, 11L }, consumer.Stored.Select(offset => offset.Offset.Value));
    }

    [Fact]
    public async Task StartAsync_ACommandTargetedAtAnotherConsumer_HandlesItAnyway()
    {
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("pepe"), consumers: "other.handler"));

        await Drive(Worker(consumer), consumer);

        Assert.Equal("pepe", _handler.Received?.Name);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_WithTheStartupGateFull_WaitsForASlotAndFreesItOnGroupJoin()
    {
        // the shared gate has a single slot, already taken: the worker must wait its turn before its
        // first consume, and once it joins its group (its signal raised) it must free the slot again.
        StartupGate gate = new StartupGate(1);
        StartupSignal signal = new StartupSignal();
        await gate.WaitAsync(TestContext.Current.CancellationToken);

        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(
            consumer,
            startupGate: gate,
            startupSignal: signal);

        await worker.StartAsync(TestContext.Current.CancellationToken);

        // slot taken → parked before subscribing: no partition held unread, nothing handled yet.
        await Assert.ThrowsAsync<TimeoutException>(
            () => consumer.Drained.WaitAsync(TimeSpan.FromMilliseconds(300), TestContext.Current.CancellationToken));
        Assert.Null(_handler.Received);
        Assert.Null(consumer.SubscribedTopic);

        // a slot frees → the worker subscribes and consumes.
        gate.Release();

        await consumer.Drained.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal("pepe", _handler.Received?.Name);

        // the worker still holds its slot (it has not joined a group in this fake); raising the signal frees it.
        Task waiter = gate.WaitAsync(TestContext.Current.CancellationToken);
        Assert.False(waiter.IsCompleted);

        signal.MarkReady();

        await waiter.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.True(waiter.IsCompletedSuccessfully);

        await worker.StopAsync(TestContext.Current.CancellationToken);
    }
}
