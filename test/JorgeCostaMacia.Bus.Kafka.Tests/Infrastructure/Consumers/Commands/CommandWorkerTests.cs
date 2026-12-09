using System.Collections.Immutable;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Errors;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Faults;
using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers.Commands;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers.Startup;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Consumers.Commands;

public sealed class CommandWorkerTests
{
    private readonly ProducerFake _producer = new ProducerFake();
    private readonly RetrySchedulerFake _scheduler = new RetrySchedulerFake();
    private readonly LifetimeFake _lifetime = new LifetimeFake();
    private readonly RecordingCommandHandler _handler = new RecordingCommandHandler();

    private CommandWorker<TestCommand, RecordingCommandHandler> Worker(
        ConsumerFake consumer,
        ImmutableList<TimeSpan>? intervals = null,
        CommandFaultHandlerBase<TestCommand, RecordingCommandHandler>? faultHandler = null,
        StartupGate? startupGate = null,
        StartupSignal? startupSignal = null,
        CommandErrorHandlerBase<TestCommand, RecordingCommandHandler>? errorHandler = null,
        bool scopedHandler = false,
        ILogger<CommandWorker<TestCommand, RecordingCommandHandler>>? logger = null
    )
    {
        ServiceCollection services = new ServiceCollection();

        // a handler that the scope creates is disposed with the scope; an instance registered as is is not.
        if (scopedHandler)
        {
            services.AddScoped(_ => _handler);
        }
        else
        {
            services.AddSingleton(_handler);
        }

        IServiceProvider provider = services
            .AddScoped<CommandErrorHandlerBase<TestCommand, RecordingCommandHandler>>(_ =>
                errorHandler
                    ?? new CommandErrorHandler<TestCommand, RecordingCommandHandler>(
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
            logger ?? NullLogger<CommandWorker<TestCommand, RecordingCommandHandler>>.Instance,
            _lifetime,
            startupGate ?? new StartupGate(8),
            startupSignal ?? new StartupSignal(),
            Deliveries.Topic,
            Deliveries.GroupId)
        {
            RewindDelay = TimeSpan.FromMilliseconds(10),
            ConsumeRetryDelay = TimeSpan.FromMilliseconds(10)
        };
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
    public async Task Dispose_AWorkerThatNeverStarted_DisposesItsConsumerAndCannotStart()
    {
        // the host disposes its services also when another service failed to start before this one.
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        worker.Dispose();
        await worker.StartAsync(TestContext.Current.CancellationToken);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        Assert.True(consumer.Disposed);
        Assert.False(consumer.Closed);
        Assert.Null(consumer.SubscribedTopic);
        Assert.Null(_handler.Received);
    }

    [Fact]
    public async Task Dispose_AWorkerThatStoppedCleanly_LeavesTheConsumerAsTheStopLeftIt()
    {
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        await Drive(worker, consumer);
        worker.Dispose();

        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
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
        // the handler fails AND the retry lane's produce fails for good (a message too large for the
        // topic): the error handler reports Unhandled and the worker escalates — the valid message must
        // end parked to .fault.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.MsgSizeTooLarge),
            new DeliveryResult<Null, byte[]>());
        _producer.FailingTopics.Add(Deliveries.Topic);
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_TheErrorHandlerThrows_EscalatesToTheFaultTopicAndStores()
    {
        // an error handler that throws is a lane that fails for good: the worker logs ErrorHandlerFailed and
        // the valid message ends parked to .fault, acked.
        _handler.Failure = new InvalidOperationException("boom");
        RecordingLogger<CommandWorker<TestCommand, RecordingCommandHandler>> logger =
            new RecordingLogger<CommandWorker<TestCommand, RecordingCommandHandler>>();
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer, errorHandler: new ThrowingCommandErrorHandler(), logger: logger), consumer);

        (string topic, _) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.fault", topic);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
        Assert.Contains((LogLevel.Error, "ErrorHandlerFailed"), logger.Logged);
    }

    [Fact]
    public async Task StartAsync_TheScopeOfADeliveryFailsToDispose_KeepsConsumingTheNext()
    {
        // the scope of a delivery is disposed after its offset is stored: a disposal that throws reaches the
        // loop, which logs ConsumeLoopFailed and goes on with the next delivery.
        _handler.DisposeFailure = new InvalidOperationException("dispose failed");
        RecordingLogger<CommandWorker<TestCommand, RecordingCommandHandler>> logger =
            new RecordingLogger<CommandWorker<TestCommand, RecordingCommandHandler>>();
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11));

        await Drive(Worker(consumer, scopedHandler: true, logger: logger), consumer);

        Assert.Equal("second", _handler.Received?.Name);
        Assert.Equal(new long[] { 10L, 11L }, consumer.Stored.Select(offset => offset.Offset.Value));
        Assert.Contains((LogLevel.Error, "ConsumeLoopFailed"), logger.Logged);
        Assert.False(_lifetime.StopRequested);
    }

    [Fact]
    public async Task StartAsync_HandlerThrowsWithBothLanesDown_RewindsAndParksWhenALaneComesBack()
    {
        // the handler fails and BOTH parking lanes fail (the retry requeue and the .fault park): the
        // delivery cannot be parked anywhere, so it is not stored — a later store on the partition would
        // bury it. The worker seeks back to it and consumes it again; once the lane is back, it is parked
        // and stored, and the loop goes on.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.TopicAuthorizationFailed),
            new DeliveryResult<Null, byte[]>());
        _producer.FailureTimes = 2;
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        Assert.Equal(10, Assert.Single(consumer.Seeks).Offset.Value);
        Assert.Equal(new long[] { 10L, 11L }, consumer.Stored.Select(offset => offset.Offset.Value));
        Assert.Equal(
            new string[] { Deliveries.Topic, Deliveries.Topic },
            _producer.Produced.Select(produced => produced.Topic));
    }

    [Fact]
    public async Task StartAsync_FaultHandlerThrows_RewindsAndKeepsConsuming()
    {
        // the last-resort catch: even the fault handler blowing up must not ack the delivery nor kill
        // the consume loop — the delivery is rewound and consumed again.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.TopicAuthorizationFailed),
            new DeliveryResult<Null, byte[]>());
        _producer.FailureTimes = 1;
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero), new ThrowingCommandFaultHandler()), consumer);

        Assert.Equal("second", _handler.Received?.Name);
        Assert.Equal(10, Assert.Single(consumer.Seeks).Offset.Value);
        Assert.Equal(new long[] { 10L, 11L }, consumer.Stored.Select(offset => offset.Offset.Value));
    }

    [Fact]
    public async Task StartAsync_ATransientFailureOfTheErrorLane_RewindsWithoutTheFaultLane()
    {
        // a broker that does not answer is not a reason to park a valid message as broken: the delivery
        // is rewound and requeued once the broker answers, and nothing goes to .fault.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_Transport),
            new DeliveryResult<Null, byte[]>());
        _producer.FailureTimes = 1;
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        Assert.Equal(10, Assert.Single(consumer.Seeks).Offset.Value);
        Assert.Equal(Deliveries.Topic, Assert.Single(_producer.Produced).Topic);
        Assert.DoesNotContain($"{Deliveries.Topic}.fault", _producer.Attempted);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
    }

    [Fact]
    public async Task StartAsync_TheSeekBackFails_KeepsConsumingTheNextDelivery()
    {
        // the partition was revoked between the failure and the seek: the seek fails, the delivery is not
        // stored, and the next owner consumes it from the last commit; this loop goes on.
        _handler.Failure = new InvalidOperationException("boom");
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.TopicAuthorizationFailed),
            new DeliveryResult<Null, byte[]>());
        _producer.FailureTimes = 2;
        ConsumerFake consumer = new ConsumerFake(
            Deliveries.Delivery(new TestCommand("first"), 10),
            Deliveries.Delivery(new TestCommand("second"), 11))
        {
            SeekFailure = new KafkaException(new Error(ErrorCode.Local_State))
        };

        await Drive(Worker(consumer, ImmutableList.Create(TimeSpan.Zero)), consumer);

        Assert.Equal("second", _handler.Received?.Name);
        Assert.Empty(consumer.Seeks);
        Assert.Equal(11, Assert.Single(consumer.Stored).Offset.Value);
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
    public async Task StopAsync_ADeliveryInFlight_FinishesItWithItsTokenIntactAndStoresIt()
    {
        // the stop cancels the consume only: the handler in flight keeps a live token and finishes, its
        // delivery is acked, and only then is the consumer closed.
        TaskCompletionSource gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _handler.Gate = gate.Task;
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        await _handler.Started.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Task stop = worker.StopAsync(TestContext.Current.CancellationToken);

        Assert.False(stop.IsCompleted);
        Assert.False(_handler.Token.IsCancellationRequested);

        gate.SetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
        Assert.True(consumer.Closed);
        Assert.True(consumer.Disposed);
    }

    [Fact]
    public async Task StopAsync_GracePeriodExpiredDuringADelivery_CancelsTheHandlerToken()
    {
        // the handler token is cancelled only when the host's shutdown timeout runs out: the delivery is
        // not stored, and the next owner consumes it again.
        _handler.Gate = new TaskCompletionSource().Task;
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        await _handler.Started.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        await worker.StopAsync(new CancellationToken(canceled: true));

        Assert.True(_handler.Token.IsCancellationRequested);
        Assert.Empty(consumer.Stored);
        Assert.False(consumer.Disposed);
    }

    [Fact]
    public async Task StartAsync_ADeliveryHandedOutAsTheStopBegins_IsNeitherHandledNorStored()
    {
        // the stop began while the consume was handing the delivery out: the loop does not start a new
        // handling, and the delivery is not stored, so the next owner consumes it.
        TaskCompletionSource handedOut = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer);
        consumer.BeforeHandOut = () =>
        {
            worker.StoppingAsync(TestContext.Current.CancellationToken).GetAwaiter().GetResult();
            handedOut.TrySetResult();
        };

        await worker.StartAsync(TestContext.Current.CancellationToken);
        await handedOut.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(Deliveries.Topic, consumer.SubscribedTopic);
        Assert.Null(_handler.Received);
        Assert.Empty(consumer.Stored);
        Assert.True(consumer.Closed);
    }

    [Fact]
    public async Task StartAsync_TheLoop_RunsOnAThreadOfItsOwnNamedAfterTheTopic()
    {
        // the blocking consume holds a thread for the life of the service: its own thread, not the pool's.
        ConsumerFake consumer = new ConsumerFake(Deliveries.Delivery(new TestCommand("pepe")));

        await Drive(Worker(consumer), consumer);

        Assert.NotEmpty(consumer.ConsumeThreads);
        Assert.All(consumer.ConsumeThreads, name => Assert.Equal($"kafka-consumer-{Deliveries.Topic}", name));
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
    public async Task StartAsync_ShutdownDuringAFaultPark_FinishesTheParkAndStores()
    {
        // the app shuts down while the fault lane is parking a delivery: the stop cancels the consume,
        // not the park — the park finishes with its token intact, the delivery is acked, and the stop
        // then closes the consumer gracefully.
        StoppingCommandFaultHandler faultHandler = new StoppingCommandFaultHandler();
        ConsumerFake consumer = new ConsumerFake(Deliveries.Garbage());
        CommandWorker<TestCommand, RecordingCommandHandler> worker = Worker(consumer, faultHandler: faultHandler);
        faultHandler.Stop = () => worker.StopAsync(TestContext.Current.CancellationToken);

        await worker.StartAsync(TestContext.Current.CancellationToken);
        Task stop = await faultHandler.Stopping.WaitAsync(
            TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        await stop.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.False(faultHandler.Canceled);
        Assert.Equal(10, Assert.Single(consumer.Stored).Offset.Value);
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
