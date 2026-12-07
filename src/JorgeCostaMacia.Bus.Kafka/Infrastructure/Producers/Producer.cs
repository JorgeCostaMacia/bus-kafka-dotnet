using System.Reflection;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;

/// <summary>
/// The bus's single outbound gate over the Kafka client — it owns the shared <c>IProducer</c> and is
/// the one place a message is produced (the <see cref="IBus"/> facade's Send/Publish and the
/// consumers' retries and error/fault parking alike). Stamps the producing host on every message
/// (captured once at construction). A failed produce is logged with the outbound delivery attached
/// (topic, body and envelope — inspectable and reinjectable from the log platform) and rethrown: the
/// caller's task still faults, awaiting still means broker-acked.
/// <para>
/// The cancellation token is honored only before the message is enqueued. Once the client holds the
/// message it is delivered whatever the caller does, so the produce waits for the broker's answer and
/// never reports a cancellation for a message that goes out.
/// </para>
/// <para>
/// The gate owns the client's life, because the client cannot be used after its disposal: a produce
/// on a disposed client crashes the process, and a delivery still pending at the disposal never
/// completes. A produce after the disposal throws <see cref="ObjectDisposedException"/>. The disposal
/// flushes for at most <see cref="_disposeFlushTimeout"/>, then fails every delivery still pending with
/// <see cref="ObjectDisposedException"/> — its outcome is unknown — and disposes the client.
/// </para>
/// </summary>
internal sealed class Producer : IProducer, IDisposable
{
    /// <summary>How long the disposal waits for the queued messages to be delivered.</summary>
    private static readonly TimeSpan _disposeFlushTimeout = TimeSpan.FromSeconds(5);

    private readonly IProducer<Null, byte[]> _producer;
    private readonly BusHealth _health;
    private readonly ILogger<Producer> _logger;

    /// <summary>Cancelled by the disposal: the deliveries still pending stop waiting. Disposed after the
    /// client.</summary>
    private readonly CancellationTokenSource _disposing = new CancellationTokenSource();

    private readonly string _hostMachineName;
    private readonly string _hostAssembly;
    private readonly string _hostAssemblyVersion;
    private readonly string _hostFrameworkVersion;
    private readonly string _hostBusVersion;
    private readonly string _hostOperatingSystemVersion;

    /// <summary>The operations on the client in progress — an enqueue, a flush, a borrowed handle. The disposal waits
    /// until none is left, so that no operation runs on a disposed client. A counter, not a lock: it holds nothing
    /// that the disposal must release.</summary>
    private int _operations;

    /// <summary>1 once the disposal began: no new operation starts.</summary>
    private int _disposed;

    /// <summary>Creates the gate over the Kafka producer it owns, the reachability tracker and the logger, capturing
    /// the host once — it never changes while the process runs.</summary>
    /// <param name="producer">The Kafka producer — the gate owns it and disposes it.</param>
    /// <param name="health">The broker-reachability tracker — every broker-acked produce reports the brokers
    /// up.</param>
    /// <param name="logger">The logger for produce failures.</param>
    public Producer(
        IProducer<Null, byte[]> producer,
        BusHealth health,
        ILogger<Producer> logger
    )
    {
        _producer = producer;
        _health = health;
        _logger = logger;

        AssemblyName? entry = Assembly.GetEntryAssembly()?.GetName();

        _hostMachineName = Environment.MachineName;
        _hostAssembly = entry?.Name ?? "unknown";
        _hostAssemblyVersion = entry?.Version?.ToString() ?? "0.0.0";
        _hostFrameworkVersion = Environment.Version.ToString();
        _hostBusVersion = typeof(Producer).Assembly.GetName().Version?.ToString() ?? "0.0.0";
        _hostOperatingSystemVersion = Environment.OSVersion.ToString();
    }

    /// <summary>The client's handle, for a dependent admin client that borrows its connections.</summary>
    /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
    public Handle Handle
    {
        get
        {
            Enter();

            try
            {
                return _producer.Handle;
            }
            finally
            {
                Exit();
            }
        }
    }

    /// <summary>Whether the gate is disposed — a probe does not borrow a disposed client.</summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) == 1;

    /// <summary>
    /// Starts an operation on the client — or on a client that shares its handle — under the gate, so the
    /// client is not disposed while the operation is handed to it.
    /// </summary>
    /// <typeparam name="TResult">The result of the operation.</typeparam>
    /// <param name="operation">The operation to start; it must not use this gate.</param>
    /// <returns>The operation's task.</returns>
    /// <exception cref="ObjectDisposedException">The producer is disposed.</exception>
    public Task<TResult> Start<TResult>(Func<Task<TResult>> operation)
    {
        Enter();

        try
        {
            return operation();
        }
        finally
        {
            Exit();
        }
    }

    /// <inheritdoc />
    public async Task Produce(
        string topic,
        Message<Null, byte[]> message,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();

        Stamp(message);

        try
        {
            await Enqueue(topic, message);

            // broker-acked: proof the brokers are reachable — the batch overload funnels through
            // here pair by pair, so every successful delivery of either path reports up.
            _health.Up();
        }
        catch (OperationCanceledException) when (_disposing.IsCancellationRequested)
        {
            throw new ObjectDisposedException(
                nameof(Producer),
                "The producer was disposed before the broker acked the message; its delivery is unknown.");
        }
        catch (ProduceException<Null, byte[]> exception) when (exception.Error.Code == ErrorCode.Local_QueueFull)
        {
            using (BusLogger.ProducerContext(topic, message))
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.ProducerQueueFull))
            {
                _logger.LogError(exception, "ProducerFailed");
            }

            throw;
        }
        catch (ProduceException<Null, byte[]> exception)
        {
            using (BusLogger.ProducerContext(topic, message))
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.SendFaulted))
            {
                _logger.LogError(exception, "ProducerFailed");
            }

            throw;
        }
    }

    /// <inheritdoc />
    public Task Produce(
        IEnumerable<KeyValuePair<string, Message<Null, byte[]>>> messages,
        CancellationToken cancellationToken = default
    )
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled(cancellationToken);
        }

        // the token is checked once, for the whole batch: a cancellation in the middle would enqueue only part
        // of it.
        return Task.WhenAll(messages.Select(message => Produce(message.Key, message.Value, CancellationToken.None)));
    }

    /// <summary>Waits until every queued message is delivered, or the token is cancelled. Does nothing once the gate
    /// is disposed — the disposal flushed.</summary>
    /// <param name="cancellationToken">A token bounding the wait.</param>
    public void Flush(CancellationToken cancellationToken)
    {
        if (!TryEnter())
        {
            return;
        }

        try
        {
            _producer.Flush(cancellationToken);
        }
        finally
        {
            Exit();
        }
    }

    /// <summary>Closes the gate to new produces, waits for the operations in progress, flushes for at most
    /// <see cref="_disposeFlushTimeout"/>, fails the deliveries still pending and disposes the client, then its own
    /// token source. Safe to call more than once.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        // an operation that started before the flag was set ends first; one that starts after it sees the flag.
        SpinWait.SpinUntil(() => Volatile.Read(ref _operations) == 0);

        try
        {
            _producer.Flush(_disposeFlushTimeout);
        }
        catch (Exception exception)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.QueuedMessagesMayBeLost))
            {
                _logger.LogWarning(exception, "FlushFailed");
            }
        }

        _disposing.Cancel();
        _producer.Dispose();
        _disposing.Dispose();
    }

    /// <summary>Hands the message to the client, which enqueues it before it returns — inside the gate, so the
    /// disposal never runs in the middle of an enqueue. Returns the delivery bound to the disposal: a delivery
    /// still pending when the client is disposed is cancelled, and the caller reports it as disposed.</summary>
    private Task<DeliveryResult<Null, byte[]>> Enqueue(
        string topic,
        Message<Null, byte[]> message
    )
    {
        Enter();

        try
        {
            // the token is read inside the gate: the disposal disposes its source only after the gate is empty.
            return _producer.ProduceAsync(topic, message, CancellationToken.None).WaitAsync(_disposing.Token);
        }
        finally
        {
            Exit();
        }
    }

    /// <summary>Starts an operation on the client.</summary>
    /// <exception cref="ObjectDisposedException">The gate is disposed.</exception>
    private void Enter() => ObjectDisposedException.ThrowIf(!TryEnter(), this);

    /// <summary>Starts an operation on the client, unless the disposal began.</summary>
    /// <returns><see langword="false"/> when the gate is disposed: the operation does not start.</returns>
    private bool TryEnter()
    {
        // the increment comes before the read of the flag, and the disposal sets the flag before it reads the count:
        // either this operation sees the flag, or the disposal waits for this operation.
        Interlocked.Increment(ref _operations);

        if (Volatile.Read(ref _disposed) == 0)
        {
            return true;
        }

        Interlocked.Decrement(ref _operations);

        return false;
    }

    /// <summary>Ends an operation on the client.</summary>
    private void Exit() => Interlocked.Decrement(ref _operations);

    /// <summary>Stamps the producing host onto the message — re-stamping so a cloned envelope carries the failing
    /// consumer's host, not the original sender's.</summary>
    private void Stamp(Message<Null, byte[]> message)
    {
        message.Headers ??= new Headers();

        TransportHeaders.Restamp(
            message.Headers,
            TransportHeaders.HostMachineName,
            TransportHeaders.ToHeader(_hostMachineName));
        TransportHeaders.Restamp(
            message.Headers,
            TransportHeaders.HostAssembly,
            TransportHeaders.ToHeader(_hostAssembly));
        TransportHeaders.Restamp(
            message.Headers,
            TransportHeaders.HostAssemblyVersion,
            TransportHeaders.ToHeader(_hostAssemblyVersion));
        TransportHeaders.Restamp(
            message.Headers,
            TransportHeaders.HostFrameworkVersion,
            TransportHeaders.ToHeader(_hostFrameworkVersion));
        TransportHeaders.Restamp(
            message.Headers,
            TransportHeaders.HostBusVersion,
            TransportHeaders.ToHeader(_hostBusVersion));
        TransportHeaders.Restamp(
            message.Headers,
            TransportHeaders.HostOperatingSystemVersion,
            TransportHeaders.ToHeader(_hostOperatingSystemVersion));
    }
}
