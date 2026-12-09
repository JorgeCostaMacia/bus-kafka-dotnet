using Confluent.Kafka;
using JorgeCostaMacia.Bus.Domain;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers.Startup;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

/// <summary>
/// Base for the hosted consumers — one per handler, one consumer loop on its topic (scale out by
/// running more app instances; the consumer group balances the partitions). The loop runs on a
/// dedicated background thread of its own, named <c>kafka-consumer-{topic}</c>: the client's consume
/// blocks, so a loop on the thread pool would hold a pool thread for the whole life of the service, and
/// a service with many consumers would starve the pool at startup. The loop is strictly sequential: a
/// handler outrunning <c>MaxPollIntervalMs</c> (5 minutes by default) evicts the consumer from the group
/// until the next consume rejoins — raise that knob for slower handlers. Its Kafka configuration arrives
/// as a ready-made <see cref="Domain.IConsumer"/> gate (settings and logging handlers wired where it is
/// composed); its contract — topic, group id — through the constructor.
/// <para>
/// The whole delivery flow lives here once: consume → filter → open one service scope for the
/// delivery → rebuild transport/context → handle → store the offset (the store is the ack; the
/// background thread commits it without blocking). The handler, its error handler and its fault
/// handler are all resolved from that per-delivery scope, so each failure gets a clean handler that
/// carries no state across deliveries. A handler failure is handed to the message's error handler,
/// which reports through <see cref="ErrorResult"/> whether it requeued, scheduled or parked; a
/// malformed delivery — or an error handler that reports <see cref="ErrorResult.Faulted"/> — is
/// handed to the fault handler. A delivery that no lane could take (a transient park failure, or both
/// lanes down) is never stored: the worker seeks back to its offset and consumes it again after a
/// backoff that doubles up to 30 seconds, so a later commit on the partition never buries it.
/// </para>
/// <para>
/// The stop has two tokens. On shutdown every consumer stops reading at once — the host calls
/// <c>StoppingAsync</c> on all of them before it stops any one — and that cancels only the consume:
/// the delivery in flight keeps its handler token and finishes its handling and its park, in parallel
/// with the other consumers. Then each loop is awaited and its consumer closed gracefully, while the
/// producer, which stops last, still takes their produces. Only when the host's shutdown timeout runs
/// out is the handler token cancelled, and the worker abandoned. A failed close is logged and the
/// consumer still disposed.
/// </para>
/// </summary>
/// <typeparam name="TContext">The context type delivered to the handler.</typeparam>
/// <typeparam name="THandler">The handler type resolved per delivery.</typeparam>
internal abstract class ConsumerWorker<TContext, THandler> : IHostedLifecycleService, IDisposable
    where TContext : IContext
    where THandler : IHandler
{
    /// <summary>The consumer group id — the consumer's identity for offsets and consumer-side filtering.</summary>
    protected string GroupId { get; }

    /// <summary>The first backoff after a rewind of a partition; each rewind in a row of the same partition doubles
    /// it, up to 30 seconds. A store on that partition resets it. Settable for the tests.</summary>
    internal TimeSpan RewindDelay
    {
        get => _rewindBackoff.FirstDelay;
        set => _rewindBackoff.FirstDelay = value;
    }

    /// <summary>The backoff before the next consume after a consume failure. Settable for the tests.</summary>
    internal TimeSpan ConsumeRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Fallback timeout before a consumer releases its startup slot when it never joins its group (e.g. more
    /// replicas than partitions), so a stalled join does not hold the slot.</summary>
    private static readonly TimeSpan _startupReleaseTimeout = TimeSpan.FromSeconds(30);

    private readonly IConsumer _consumer;

    /// <summary>The backoff of the rewinds, one count per partition.</summary>
    private readonly RewindBackoff _rewindBackoff = new RewindBackoff();

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger _logger;
    private readonly IHostApplicationLifetime _lifetime;
    private readonly StartupGate _startupGate;
    private readonly StartupSignal _startupSignal;

    private readonly string _topic;

    /// <summary>Cancelled when the stop begins: ends the consume, and only the consume.</summary>
    private readonly CancellationTokenSource _stopConsuming = new CancellationTokenSource();

    /// <summary>Cancelled when the host's shutdown timeout runs out: the token of the handlers and of the error and
    /// fault lanes.</summary>
    private readonly CancellationTokenSource _abortHandling = new CancellationTokenSource();

    /// <summary>Completes when the loop's thread ends.</summary>
    private readonly TaskCompletionSource _loop
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _started;
    private int _startupSlotReleased;
    private int _consumerDisposed;

    /// <summary>The wait before the next consume, set by a rewind of the current delivery.</summary>
    private TimeSpan? _rewindDelay;

    /// <summary>Creates the consumer over its inbound gate, the scope factory, the logger, the startup gate/signal
    /// and its contract.</summary>
    /// <param name="consumer">The inbound gate over the Kafka client — its settings and logging handlers already
    /// wired.</param>
    /// <param name="scopeFactory">The factory creating one service scope per delivered message — the handler and its
    /// error and fault handlers are resolved from it.</param>
    /// <param name="logger">The logger for the deliveries.</param>
    /// <param name="lifetime">The application lifetime — stopped when the client reports an unrecoverable
    /// state.</param>
    /// <param name="startupGate">The shared gate bounding how many consumers connect at once at startup.</param>
    /// <param name="startupSignal">This consumer's one-shot signal, raised by its partition-assignment callback when it
    /// joins its group.</param>
    /// <param name="topic">The Kafka topic the consumer subscribes to.</param>
    /// <param name="groupId">The consumer group id — the consumer's identity for offsets and consumer-side
    /// filtering.</param>
    protected ConsumerWorker(
        IConsumer consumer,
        IServiceScopeFactory scopeFactory,
        ILogger logger,
        IHostApplicationLifetime lifetime,
        StartupGate startupGate,
        StartupSignal startupSignal,
        string topic,
        string groupId
    )
    {
        _consumer = consumer;
        _scopeFactory = scopeFactory;
        _logger = logger;
        _lifetime = lifetime;
        _startupGate = startupGate;
        _startupSignal = startupSignal;
        _topic = topic;
        GroupId = groupId;
    }

    /// <summary>Starts the consumer loop on its own background thread; the loop subscribes to the topic once it has
    /// its startup slot.</summary>
    /// <param name="cancellationToken">A token to cancel startup.</param>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _started, 1) == 1)
        {
            return Task.CompletedTask;
        }

        // a background thread: a loop that the stop abandoned must not keep the process alive.
        Thread thread = new Thread(Run)
        {
            Name = $"kafka-consumer-{_topic}",
            IsBackground = true
        };

        thread.Start();

        return Task.CompletedTask;
    }

    /// <summary>Nothing to do before the start.</summary>
    /// <param name="cancellationToken">A token to cancel startup.</param>
    public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Nothing to do after the start.</summary>
    /// <param name="cancellationToken">A token to cancel startup.</param>
    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>
    /// Stops the consume as soon as the application starts to stop. The host calls this on every
    /// service before it calls <see cref="StopAsync"/> on any one, and it calls <see cref="StopAsync"/> one
    /// service at a time: without this, the last consumers would keep reading new deliveries while the
    /// first ones stop, and the shared grace period could run out before their turn. The delivery in
    /// flight is not cancelled: it finishes.
    /// </summary>
    /// <param name="cancellationToken">A token bounding the stop.</param>
    public Task StoppingAsync(CancellationToken cancellationToken) => _stopConsuming.CancelAsync();

    /// <summary>Nothing to do after the stop.</summary>
    /// <param name="cancellationToken">A token bounding the stop.</param>
    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>
    /// Stops the consume, waits for the delivery in flight to finish and closes the consumer gracefully —
    /// <c>Close</c> commits the final stored offsets, with <c>EnableAutoCommit</c> on (the default; off, nothing
    /// commits them). Under static membership (<c>GroupInstanceId</c>, the default) a closing member does not leave the group: a restart within the session timeout reclaims its
    /// assignment with no rebalance, and eviction is by session timeout only. When the shutdown's grace period
    /// runs out before the loop ends, the handler token is cancelled and the worker is abandoned instead of
    /// failing the host's stop: disposing under a live loop is unsafe, so the consumer is evicted by session
    /// timeout and the process teardown reclaims it. The token sources are not disposed: a delivery still in
    /// flight reads them, and a worker lives as long as the application.
    /// </summary>
    /// <param name="cancellationToken">A token bounding how long the stop may wait — the host's shutdown
    /// timeout.</param>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        // never started, or disposed before it started: there is no loop to wait for.
        if (Volatile.Read(ref _started) == 0 || Volatile.Read(ref _consumerDisposed) == 1)
        {
            return;
        }

        await _stopConsuming.CancelAsync();

        try
        {
            await _loop.Task.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // the grace period ran out: the handler in flight sees its token cancelled now, not before.
            await _abortHandling.CancelAsync();

            using (BusLogger.WorkerContext(_topic, GroupId))
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.WorkerAbandoned))
            {
                _logger.LogWarning("StopCanceled");
            }

            return;
        }

        // a close that fails (after a fatal error, or with a callback's exception to rethrow) must not fail
        // the host's stop: it is logged, and the consumer is disposed all the same.
        try
        {
            _consumer.Close();
        }
        catch (Exception exception)
        {
            using (BusLogger.WorkerContext(_topic, GroupId))
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.WorkerStopped))
            {
                _logger.LogWarning(exception, "CloseFailed");
            }
        }
        finally
        {
            DisposeConsumer();
        }
    }

    /// <summary>
    /// Disposes the consumer of a worker that never started. The host disposes its services also when it stops
    /// before it starts this one (another service failed to start), and the consumer is built with the worker: it
    /// would stay open. The worker cannot start after it. A worker that started is not touched here: its stop
    /// disposes the consumer, or abandons it with a live loop, where a disposal is unsafe.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.CompareExchange(ref _started, 1, 0) == 0)
        {
            DisposeConsumer();
        }
    }

    /// <summary>Builds the concrete context for a delivery from its transport.</summary>
    /// <param name="result">The delivered message.</param>
    /// <param name="transport">The delivery's transport.</param>
    /// <returns>The context handed to the handler.</returns>
    protected abstract TContext CreateContext(
        ConsumeResult<Ignore, byte[]> result,
        Transport transport
    );

    /// <summary>Invokes the concrete handler for a delivery.</summary>
    /// <param name="handler">The handler resolved from the delivery's service scope.</param>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    protected abstract Task Handle(
        THandler handler,
        TContext context,
        CancellationToken cancellationToken
    );

    /// <summary>
    /// Hands the failed delivery to the message's error handler — resolved from the delivery's service
    /// scope, so it is clean — over the context already built (the message deserialized once) and the
    /// bytes that arrived, and reports how it left it.
    /// </summary>
    /// <param name="services">The delivery's service scope, the error handler is resolved from.</param>
    /// <param name="context">The failed delivery's context.</param>
    /// <param name="body">The bytes of the delivery as they arrived — what a retry produces again and the
    /// <c>.error</c> record parks, so a field this consumer does not know is not lost.</param>
    /// <param name="exception">The handling failure.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>How the error handler left the delivery.</returns>
    protected abstract Task<ErrorResult> HandleError(
        IServiceProvider services,
        TContext context,
        byte[] body,
        Exception exception,
        CancellationToken cancellationToken
    );

    /// <summary>
    /// Hands the broken (or relayed) delivery to the message's fault handler — resolved from the
    /// delivery's service scope, so it is clean — over the raw materials of the broken delivery (the
    /// concrete side builds its own fault context, since the body is raw either way), and reports how
    /// it left it.
    /// </summary>
    /// <param name="services">The delivery's service scope, the fault handler is resolved from.</param>
    /// <param name="body">The delivered raw body — never deserialized, it is the thing that could not be
    /// trusted.</param>
    /// <param name="transport">The broken delivery's transport.</param>
    /// <param name="exception">The failure that broke the delivery.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>How the fault handler left the delivery.</returns>
    protected abstract Task<FaultResult> HandleFault(
        IServiceProvider services,
        byte[] body,
        Transport transport,
        Exception exception,
        CancellationToken cancellationToken
    );

    /// <summary>
    /// Consumer-side filtering — whether the delivery targets other consumers and is skipped (and
    /// acked). Point-to-point consumers keep the default (never); pub/sub consumers override it.
    /// </summary>
    /// <param name="result">The delivered message.</param>
    /// <returns>Whether the delivery is skipped.</returns>
    protected virtual bool Filtered(ConsumeResult<Ignore, byte[]> result) => false;

    /// <summary>The loop's thread: runs the loop and completes <see cref="_loop"/> when it ends.</summary>
    private void Run()
    {
        try
        {
            Consume();

            _loop.TrySetResult();
        }
        catch (Exception exception)
        {
            _loop.TrySetException(exception);
        }
    }

    /// <summary>
    /// Waits for a startup slot from the shared <see cref="StartupGate"/> before the first consume, so
    /// a service with many consumers does not open every broker connection in the same instant, then
    /// arranges to release the slot once this consumer has connected — leaving the loop free to run.
    /// A shutdown during the wait means no slot was acquired: nothing to release.
    /// </summary>
    private void AwaitStartupSlot()
    {
        try
        {
            _startupGate.WaitAsync(_stopConsuming.Token).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException)
        {
            return;
        }

        _ = ReleaseStartupSlotWhenReady(_stopConsuming.Token);
    }

    /// <summary>
    /// Releases the startup slot as soon as this consumer joins its group (its <see cref="StartupSignal"/>
    /// is raised), or after <see cref="_startupReleaseTimeout"/> as a fallback — so an idle topic that has
    /// not assigned yet, or a slow connect, never holds the slot indefinitely. Released exactly once,
    /// whichever comes first (join, timeout or shutdown).
    /// </summary>
    /// <param name="cancellationToken">The stop's token.</param>
    private async Task ReleaseStartupSlotWhenReady(CancellationToken cancellationToken)
    {
        try
        {
            await _startupSignal.Ready.WaitAsync(_startupReleaseTimeout, cancellationToken);
        }
        catch (TimeoutException)
        {
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            ReleaseStartupSlot();
        }
    }

    /// <summary>Releases this consumer's startup slot back to the gate, exactly once.</summary>
    private void ReleaseStartupSlot()
    {
        if (Interlocked.Exchange(ref _startupSlotReleased, 1) == 0)
        {
            _startupGate.Release();
        }
    }

    /// <summary>
    /// The consumer loop — the delivery flow with each failure in its own lane: our shutdown exits
    /// through the while condition; a consume error backs off and retries (the client reconnects on its
    /// own; a fatal one stops the application); any other unexpected failure in an iteration — such as a
    /// post-handle scope disposal surfaced from the delivery — backs off too, logged distinctly as a
    /// loop failure rather than a consume retry; a malformed delivery goes to the fault handler; every
    /// other handling failure goes to the error handler, and to the fault handler when it reports
    /// <see cref="ErrorResult.Faulted"/> or fails for good (<see cref="ErrorResult.Unhandled"/>). A
    /// dealt-with delivery is acked; one that no lane could take is rewound and consumed again after a
    /// backoff.
    /// <para>
    /// The loop owns its thread, which has no <see cref="SynchronizationContext"/>: the handling is async and
    /// is waited for here with <c>GetAwaiter().GetResult()</c>. Its continuations run on the thread pool and
    /// never need this thread back, so the wait cannot deadlock.
    /// </para>
    /// </summary>
    private void Consume()
    {
        using IDisposable scope = BusLogger.WorkerContext(_topic, GroupId);

        AwaitStartupSlot();

        // subscribed only with the slot: a consumer that joins its group is assigned partitions, and it
        // must read them at once, not hold them unread while it waits for its turn.
        // A subscribe that fails (an invalid topic name) would leave the consumer deaf: it stops the
        // application, as a fatal consume error does.
        if (_stopConsuming.IsCancellationRequested)
        {
            return;
        }

        try
        {
            _consumer.Subscribe(_topic);
        }
        catch (Exception exception)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.ApplicationStopped))
            {
                _logger.LogCritical(exception, "SubscribeFailed");
            }

            // a failure, not a clean stop: the process exits with a failure code, so a supervisor that
            // restarts on failure restarts it.
            Environment.ExitCode = 1;
            _lifetime.StopApplication();

            return;
        }

        while (!_stopConsuming.IsCancellationRequested)
        {
            IDisposable? logContext = null;

            _rewindDelay = null;

            try
            {
                ConsumeResult<Ignore, byte[]> result = _consumer.Consume(_stopConsuming.Token);

                // a delivery handed out as the stop began is not handled: it is not stored either, so the
                // next owner of the partition consumes it again.
                if (_stopConsuming.IsCancellationRequested)
                {
                    break;
                }

                logContext = BusLogger.ConsumerContext(result);

                if (Filtered(result))
                {
                    Store(result);

                    continue;
                }

                Deliver(result).GetAwaiter().GetResult();
            }
            catch (OperationCanceledException) when (_stopConsuming.IsCancellationRequested)
            {
                using (BusLogger.DescriptionContext(BusLoggerDescriptions.WorkerStopped))
                {
                    _logger.LogInformation("ConsumeCanceled");
                }
            }
            catch (ConsumeException exception) when (exception.Error.IsFatal)
            {
                using (BusLogger.DescriptionContext(BusLoggerDescriptions.ApplicationStopped))
                {
                    _logger.LogCritical(exception, "ConsumeFailed");
                }

                Environment.ExitCode = 1;
                _lifetime.StopApplication();

                return;
            }
            catch (ConsumeException exception)
            {
                using (BusLogger.DescriptionContext(BusLoggerDescriptions.ConsumeRetried))
                {
                    _logger.LogError(exception, "ConsumeFailed");
                }

                Pause(ConsumeRetryDelay);
            }
            catch (Exception exception)
            {
                using (BusLogger.DescriptionContext(BusLoggerDescriptions.ConsumeLoopFailed))
                {
                    _logger.LogError(exception, "ConsumeLoopFailed");
                }

                Pause(ConsumeRetryDelay);
            }
            finally
            {
                logContext?.Dispose();
            }

            if (_rewindDelay is TimeSpan rewindDelay)
            {
                Pause(rewindDelay);
            }
        }
    }

    /// <summary>
    /// The per-delivery flow inside its own service scope: rebuild the context, handle it (the handler
    /// resolved from the scope) and store the offset. The two steps fail into different lanes — a
    /// context that cannot be built is a malformed delivery and goes to the fault handler, while any
    /// exception thrown by the handler itself (whatever its type) goes to the error handler and its
    /// retry ladder (which still relays to the fault handler when it reports
    /// <see cref="ErrorResult.Faulted"/>, e.g. an envelope whose lazy getters cannot be read). The
    /// handler and its error and fault handlers are all resolved from this scope and disposed —
    /// asynchronously — when the delivery ends, so each failure gets a clean handler; a disposal that
    /// throws surfaces to the loop rather than tearing it down. A cancellation after the grace period
    /// is rethrown for the loop to exit through.
    /// </summary>
    /// <param name="result">The delivered message.</param>
    private async Task Deliver(ConsumeResult<Ignore, byte[]> result)
    {
        CancellationToken cancellationToken = _abortHandling.Token;

        await using AsyncServiceScope services = _scopeFactory.CreateAsyncScope();

        TContext context;

        try
        {
            context = CreateContext(result, Transport.Create(result));
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            await Fault(services.ServiceProvider, result, exception, cancellationToken);

            return;
        }

        try
        {
            await Handle(services.ServiceProvider.GetRequiredService<THandler>(), context, cancellationToken);

            Store(result);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            await Error(services.ServiceProvider, result, context, exception, cancellationToken);
        }
    }

    /// <summary>
    /// A handling failure: hands the delivery to the error handler resolved from its scope and acts on
    /// its verdict — a requeue, schedule or park acks it; a transient failure of the lane rewinds it; a
    /// report of <see cref="ErrorResult.Faulted"/> hands it to the fault handler. An error handler that
    /// fails for good — its produce reports <see cref="ErrorResult.Unhandled"/> or it throws — also
    /// escalates to the fault handler: an unmanageable failure belongs to the fault lane, where the
    /// message stays available even when the retry lane's infrastructure is broken.
    /// </summary>
    private async Task Error(
        IServiceProvider services,
        ConsumeResult<Ignore, byte[]> result,
        TContext context,
        Exception exception,
        CancellationToken cancellationToken
    )
    {
        ErrorResult outcome;

        try
        {
            outcome = await HandleError(services, context, result.Message.Value, exception, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception failure)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.EscalatedToFaultHandler))
            {
                _logger.LogError(failure, "ErrorHandlerFailed");
            }

            outcome = ErrorResult.Unhandled;
        }

        switch (outcome)
        {
            case ErrorResult.Retried or ErrorResult.Scheduled or ErrorResult.Parked:
                Store(result);
                break;

            // the grace period ran out during the error lane: its produce or schedule was cancelled, not
            // refused. The delivery stays unacked for the next owner to redeliver, and nothing goes to the
            // fault lane.
            case ErrorResult.Unhandled when cancellationToken.IsCancellationRequested:
                break;

            // the handler already logged the transient failure.
            case ErrorResult.Transient:
                Rewind(result);
                break;

            case ErrorResult.Faulted or ErrorResult.Unhandled:
                await Fault(services, result, exception, cancellationToken);
                break;
        }
    }

    /// <summary>
    /// A broken (or relayed) delivery: hands it to the fault handler resolved from its scope and acks
    /// it when the handler parks it. A delivery that the fault handler could not park — it reports
    /// <see cref="FaultResult.Unhandled"/> or it throws — is rewound to its offset: no lane holds it, so it
    /// must not be committed past. A cancellation after the grace period is rethrown, unlogged, for the
    /// loop to exit through.
    /// </summary>
    private async Task Fault(
        IServiceProvider services,
        ConsumeResult<Ignore, byte[]> result,
        Exception exception,
        CancellationToken cancellationToken
    )
    {
        try
        {
            FaultResult outcome = await HandleFault(
                services,
                result.Message.Value,
                Transport.Create(result),
                exception,
                cancellationToken);

            if (outcome is FaultResult.Parked)
            {
                Store(result);

                return;
            }

            // the grace period ran out: the park was reported undone because the produce was cancelled — the
            // delivery stays unacked and the next owner redelivers it.
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            using (BusLogger.DescriptionContext(BusLoggerDescriptions.DeliveryRewound))
            {
                _logger.LogError(exception, "FaultParkFailed");
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // the grace period ran out, not a failure — rethrown for the loop to exit through.
            throw;
        }
        catch (Exception failure)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.DeliveryRewound))
            {
                _logger.LogError(failure, "FaultHandlerFailed");
            }
        }

        Rewind(result);
    }

    /// <summary>
    /// Seeks the partition back to the delivery's offset, so that the next consume hands it out again, and
    /// arms the backoff the loop waits before that consume. The offset is not stored. A seek that fails (the
    /// partition was revoked meanwhile) is logged: the next owner consumes the delivery from the last commit.
    /// </summary>
    private void Rewind(ConsumeResult<Ignore, byte[]> result)
    {
        _rewindDelay = _rewindBackoff.Rewound(result.TopicPartition);

        try
        {
            _consumer.Seek(result.TopicPartitionOffset);
        }
        catch (Exception exception)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.DeliveryBuried))
            {
                _logger.LogError(exception, "SeekFailed");
            }
        }
    }

    /// <summary>Disposes the consumer once.</summary>
    private void DisposeConsumer()
    {
        if (Interlocked.Exchange(ref _consumerDisposed, 1) == 0)
        {
            _consumer.Dispose();
        }
    }

    /// <summary>Waits on the loop's thread, and returns at once when the stop begins.</summary>
    private void Pause(TimeSpan delay) => _stopConsuming.Token.WaitHandle.WaitOne(delay);

    private void Store(ConsumeResult<Ignore, byte[]> result)
    {
        try
        {
            _consumer.StoreOffset(result);

            _rewindBackoff.Stored(result.TopicPartition);
        }
        catch (KafkaException exception) when (exception.Error.Code == ErrorCode.Local_State)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.RedeliveredToNewOwner))
            {
                _logger.LogWarning("PartitionLost");
            }
        }
        catch (Exception exception)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.DeliveryNotAcked))
            {
                _logger.LogWarning(exception, "StoreFailed");
            }
        }
    }
}
