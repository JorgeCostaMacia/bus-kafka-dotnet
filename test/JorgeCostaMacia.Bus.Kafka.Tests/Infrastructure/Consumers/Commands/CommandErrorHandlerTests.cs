using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain.Commands.Errors;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers.Commands;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Consumers.Commands;

public sealed class CommandErrorHandlerTests
{
    private class BaseFailure : Exception;

    private sealed class DerivedFailure : BaseFailure;

    private readonly ProducerFake _producer = new ProducerFake();
    private readonly RetrySchedulerFake _scheduler = new RetrySchedulerFake();

    private CommandErrorHandler<TestCommand, RecordingCommandHandler> CommandError(
        ImmutableList<TimeSpan>? intervals = null,
        ImmutableList<Type>? excludes = null,
        bool scheduler = true,
        ILogger? logger = null
    )
        => new CommandErrorHandler<TestCommand, RecordingCommandHandler>(
            _producer,
            scheduler ? _scheduler : null,
            logger ?? NullLogger.Instance,
            Deliveries.Topic,
            Deliveries.GroupId,
            intervals ?? ImmutableList<TimeSpan>.Empty,
            excludes ?? ImmutableList<Type>.Empty);

    [Fact]
    public async Task Handle_ARecordTooLargeForTheBroker_ParksItCutWithTheMessageKept()
    {
        RecordingLogger<CommandErrorHandlerTests> logger = new RecordingLogger<CommandErrorHandlerTests>();
        _producer.Failure = TooLarge();
        _producer.FailureTimes = 1;
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            new InvalidOperationException(new string('x', 10_000)));

        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(logger: logger);
        await sut.Handle(context, TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal(new string[] { $"{Deliveries.Topic}.error", $"{Deliveries.Topic}.error" }, _producer.Attempted);
        Message<Null, byte[]> message = Assert.Single(_producer.Produced).Message;

        JsonElement body = JsonSerializer.Deserialize<JsonElement>(message.Value);
        Assert.Equal(
            new string('x', ParkRecordCut.ErrorMessageLength) + "[truncated, 10000 bytes]",
            body.GetProperty("error").GetProperty("message").GetString());
        Assert.Equal("pepe", body.GetProperty("message").GetProperty("name").GetString());
        Assert.Equal(10, body.GetProperty("offset").GetInt64());
        Assert.Equal(Deliveries.GroupId, Deliveries.Header(message, TransportHeaders.ErrorGroupId));
        Assert.Contains((LogLevel.Warning, "ParkRecordCut"), logger.Logged);
    }

    [Fact]
    public async Task Handle_ABodyTooLargeForTheBroker_ParksItsTextCut()
    {
        _producer.Failure = TooLarge();
        _producer.FailureTimes = 1;
        byte[] arrived = Encoding.UTF8.GetBytes(
            "{\"name\":\"" + new string('p', ParkRecordCut.MessageLength) + "\"}");
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            new InvalidOperationException("boom"))
        {
            Body = arrived
        };

        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError();
        await sut.Handle(context, TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        JsonElement body = JsonSerializer.Deserialize<JsonElement>(Assert.Single(_producer.Produced).Message.Value);
        string message = body.GetProperty("message").GetString()!;
        Assert.StartsWith("{\"name\":\"ppp", message);
        Assert.EndsWith($"[truncated, {arrived.Length} bytes]", message);
        Assert.Equal("boom", body.GetProperty("error").GetProperty("message").GetString());
    }

    [Fact]
    public async Task Handle_ACutRecordTooLargeAsWell_ReportsUnhandled()
    {
        _producer.Failure = TooLarge();
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            new InvalidOperationException("boom"));

        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError();
        await sut.Handle(context, TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
        Assert.Equal(2, _producer.Attempted.Count);
        Assert.Empty(_producer.Produced);
    }

    private static ProduceException<Null, byte[]> TooLarge()
        => new ProduceException<Null, byte[]>(
            new Error(ErrorCode.MsgSizeTooLarge),
            new DeliveryResult<Null, byte[]>());

    [Fact]
    public async Task Handle_MissingRetryCountHeader_ReportsFaulted()
    {
        // an envelope whose retry count cannot be read is unreadable for the ladder: the handler
        // reports Faulted so the worker relays the delivery to the fault lane instead of retrying.
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.BareTransport(),
            new InvalidOperationException("boom"));

        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError();
        await sut.Handle(context, TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Faulted, sut.Result);
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Handle_NoLadder_ParksToTheErrorTopic()
    {
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            new InvalidOperationException("boom"));

        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError();
        await sut.Handle(context, TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        (string topic, Message<Null, byte[]> message) = Assert.Single(_producer.Produced);
        Assert.Equal($"{Deliveries.Topic}.error", topic);

        JsonElement body = JsonSerializer.Deserialize<JsonElement>(message.Value);
        Assert.Equal(
            typeof(InvalidOperationException).FullName,
            body.GetProperty("error").GetProperty("type").GetString());
        Assert.Equal("boom", body.GetProperty("error").GetProperty("message").GetString());
        Assert.Equal(Deliveries.GroupId, body.GetProperty("groupId").GetString());
        Assert.Equal(Deliveries.Topic, body.GetProperty("topic").GetString());
        Assert.Equal(0, body.GetProperty("partition").GetInt32());
        Assert.Equal(10, body.GetProperty("offset").GetInt64());
        Assert.Equal("pepe", body.GetProperty("message").GetProperty("name").GetString());

        Assert.Equal(
            typeof(InvalidOperationException).FullName,
            Deliveries.Header(message, TransportHeaders.ErrorType));
        Assert.Equal(Deliveries.GroupId, Deliveries.Header(message, TransportHeaders.ErrorGroupId));
    }

    [Fact]
    public async Task Handle_ATracedDeliveryWithNoLadder_ParksItWithTheTraceHeaders()
    {
        Guid aggregateId = Guid.NewGuid();
        Guid aggregateCorrelationId = Guid.NewGuid();
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(aggregateId: aggregateId, aggregateCorrelationId: aggregateCorrelationId),
            new InvalidOperationException());

        await CommandError().Handle(context, TestContext.Current.CancellationToken);

        Message<Null, byte[]> message = Assert.Single(_producer.Produced).Message;
        Assert.True(
            message.Headers.TryGetLastBytes(TransportHeaders.AggregateId, out byte[] id)
                && new Guid(id) == aggregateId);
        Assert.True(
            message.Headers.TryGetLastBytes(TransportHeaders.AggregateCorrelationId, out byte[] correlation)
                && new Guid(correlation) == aggregateCorrelationId);
    }

    [Fact]
    public async Task Handle_ANestedExceptionWithData_ParksTheFullChainAndTheHost()
    {
        Exception failure = new InvalidOperationException(
            "outer",
            new FormatException("the real cause"));
        failure.Data["field"] = "required";
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            failure);

        await CommandError().Handle(context, TestContext.Current.CancellationToken);

        JsonElement body = JsonSerializer.Deserialize<JsonElement>(Assert.Single(_producer.Produced).Message.Value);
        JsonElement error = body.GetProperty("error");
        Assert.Equal("the real cause", error.GetProperty("innerError").GetProperty("message").GetString());
        Assert.Contains(nameof(FormatException), error.GetProperty("innerError").GetProperty("type").GetString());
        Assert.Equal("required", error.GetProperty("data").GetProperty("field").GetString());
        Assert.Equal(Environment.MachineName, body.GetProperty("machineName").GetString());
    }

    [Fact]
    public async Task Handle_ZeroInterval_RequeuesToTheTopicTail()
    {
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Retried, sut.Result);
        (string topic, Message<Null, byte[]> message) = Assert.Single(_producer.Produced);
        Assert.Equal(Deliveries.Topic, topic);
        Assert.Equal("1", Deliveries.Header(message, TransportHeaders.RetryCount));
        Assert.Empty(_scheduler.Scheduled);
    }

    [Fact]
    public async Task Handle_PositiveInterval_SchedulesTheRetry()
    {
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.FromMinutes(5)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Scheduled, sut.Result);
        Assert.Empty(_producer.Produced);
        (string topic, string groupId, _, Headers headers, _) = Assert.Single(_scheduler.Scheduled);
        Assert.Equal(Deliveries.Topic, topic);
        Assert.Equal(Deliveries.GroupId, groupId);
        Assert.True(
            headers.TryGetLastBytes(TransportHeaders.RetryCount, out byte[] retry)
                && Encoding.UTF8.GetString(retry) == "1");
    }

    [Fact]
    public async Task Handle_ZeroInterval_LogsHandlerFailedAsWarning()
    {
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero),
            logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Retried, sut.Result);
        Assert.Equal((LogLevel.Warning, "HandlerFailed"), Assert.Single(logger.Logged));
    }

    [Fact]
    public async Task Handle_PositiveInterval_LogsHandlerFailedAsWarning()
    {
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.FromMinutes(5)),
            logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Scheduled, sut.Result);
        Assert.Equal((LogLevel.Warning, "HandlerFailed"), Assert.Single(logger.Logged));
    }

    [Fact]
    public async Task Handle_MissingRetryCountHeader_LogsErrorHandlerFailed()
    {
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.BareTransport(),
                new InvalidOperationException("boom")),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Faulted, sut.Result);
        Assert.Contains((LogLevel.Error, "ErrorHandlerFailed"), logger.Logged);
        Assert.DoesNotContain((LogLevel.Error, "HandlerFailed"), logger.Logged);
    }

    [Fact]
    public async Task Handle_LadderExhausted_ParksToTheErrorTopic()
    {
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero, TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: 2),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal($"{Deliveries.Topic}.error", Assert.Single(_producer.Produced).Topic);
    }

    [Fact]
    public async Task Handle_ASubclassOfAnExcludedException_ParksWithoutRetrying()
    {
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero),
            ImmutableList.Create(typeof(BaseFailure)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new DerivedFailure()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal($"{Deliveries.Topic}.error", Assert.Single(_producer.Produced).Topic);
    }

    [Fact]
    public async Task Handle_PositiveIntervalWithoutAScheduler_ParksAsTerminal()
    {
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.FromMinutes(5)),
            scheduler: false);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal($"{Deliveries.Topic}.error", Assert.Single(_producer.Produced).Topic);
        Assert.Empty(_scheduler.Scheduled);
    }

    [Fact]
    public async Task Handle_SchedulerFails_ReportsTransient()
    {
        _scheduler.Failure = new InvalidOperationException("scheduler down");
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.FromMinutes(5)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Transient, sut.Result);
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Handle_RequeueProduceTimesOut_ReportsTransient()
    {
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_MsgTimedOut),
            new DeliveryResult<Null, byte[]>());
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Transient, sut.Result);
    }

    [Fact]
    public async Task Handle_RequeueProduceFailsForGood_LeavesUnhandled()
    {
        // a failure that a retry does not fix (a message too large for the topic) escalates to the fault lane.
        _producer.Failure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.MsgSizeTooLarge),
            new DeliveryResult<Null, byte[]>());
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Handle_AProducerDisposedOrTimedOut_ReportsTransient(bool disposed)
    {
        // a producer that the shutdown disposed, or a produce that timed out, says nothing about the message.
        _producer.Failure = disposed ? new ObjectDisposedException("Producer") : new TimeoutException();
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError();

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Transient, sut.Result);
    }

    [Fact]
    public async Task Handle_ARetry_RequeuesTheBytesAsTheyArrived()
    {
        // a field this consumer does not know is not lost on the way back to the topic.
        byte[] arrived = Encoding.UTF8.GetBytes("""{"name":"pepe","extra":{"kept":true}}""");
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException())
            { Body = arrived },
            TestContext.Current.CancellationToken);

        Assert.Equal(arrived, Assert.Single(_producer.Produced).Message.Value);
    }

    [Fact]
    public async Task Handle_ADelayedRetry_SchedulesTheBytesAsTheyArrived()
    {
        byte[] arrived = Encoding.UTF8.GetBytes("""{"name":"pepe","extra":{"kept":true}}""");
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.FromMinutes(5)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException())
            { Body = arrived },
            TestContext.Current.CancellationToken);

        Assert.Equal(arrived, Assert.Single(_scheduler.Scheduled).Body);
    }

    [Fact]
    public async Task Handle_NoLadder_ParksTheMessageAsItArrived()
    {
        // the .error record holds the message as it arrived, so a replay sends back every field.
        byte[] arrived = Encoding.UTF8.GetBytes("""{"name":"pepe","extra":{"kept":true}}""");
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError();

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException("boom"))
            { Body = arrived },
            TestContext.Current.CancellationToken);

        JsonElement body = JsonSerializer.Deserialize<JsonElement>(Assert.Single(_producer.Produced).Message.Value);
        Assert.True(body.GetProperty("message").GetProperty("extra").GetProperty("kept").GetBoolean());
        Assert.Equal("pepe", body.GetProperty("message").GetProperty("name").GetString());
        Assert.Equal("boom", body.GetProperty("error").GetProperty("message").GetString());
    }

    [Fact]
    public async Task Handle_ASecondRetry_ContinuesTheCumulativeCount()
    {
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: 1),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Retried, sut.Result);
        Assert.Equal("2", Deliveries.Header(Assert.Single(_producer.Produced).Message, TransportHeaders.RetryCount));
    }

    [Fact]
    public async Task Handle_ShutdownWhileParking_LeavesUnhandledSilently()
    {
        // a deploy cancels the token mid-park. Unhandled is the only safe answer — the delivery stays
        // unacked, so whoever is still running gets it — and it must be SILENT: the generic catch logs
        // "ProducerFailed" at Error, and a routine shutdown must not put an error in the log.
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        _producer.Failure = new OperationCanceledException();
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
        Assert.DoesNotContain(logger.Logged, entry => entry.Level >= LogLevel.Error);
    }

    [Fact]
    public async Task Handle_ShutdownWhileScheduling_LeavesUnhandledSilently()
    {
        // same during a delayed retry: cancelling the schedule must not read as a scheduler outage.
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        _scheduler.Failure = new OperationCanceledException();
        CommandErrorHandler<TestCommand, RecordingCommandHandler> sut = CommandError(
            ImmutableList.Create(TimeSpan.FromMinutes(5)),
            logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
        Assert.Empty(_producer.Produced);
        Assert.DoesNotContain(logger.Logged, entry => entry.Level >= LogLevel.Error);
    }
}
