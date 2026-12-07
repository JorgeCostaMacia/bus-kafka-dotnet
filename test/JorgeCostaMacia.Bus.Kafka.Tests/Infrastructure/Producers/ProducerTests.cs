using System.Text;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;
using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.Logging.Abstractions;
using KafkaProducer = JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers.Producer;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Producers;

public sealed class ProducerTests
{
    private readonly KafkaProducerFake _kafka = new KafkaProducerFake();
    private readonly BusHealth _health = new BusHealth();

    private KafkaProducer Sut() => new KafkaProducer(_kafka, _health, NullLogger<KafkaProducer>.Instance);

    private static Message<Null, byte[]> Message(string value = "{}")
        => new Message<Null, byte[]>() { Value = Encoding.UTF8.GetBytes(value) };

    [Fact]
    public async Task Produce_Success_ForwardsToTheClient()
    {
        await Sut().Produce("orders", Message("hi"), TestContext.Current.CancellationToken);

        (string topic, _) = Assert.Single(_kafka.Produced);
        Assert.Equal("orders", topic);
    }

    [Fact]
    public async Task Produce_Success_ReportsTheBrokersUp()
    {
        _health.Down();

        await Sut().Produce("orders", Message(), TestContext.Current.CancellationToken);

        Assert.True(_health.IsUp);
    }

    [Fact]
    public async Task Produce_Failure_DoesNotReportTheBrokersUp()
    {
        // only a broker-acked produce is the reachability proof: a failed one must leave the state
        // where it was, so a down bus does not flip up on a produce that never reached a broker.
        _health.Down();
        _kafka.ProduceFailure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_MsgTimedOut),
            new DeliveryResult<Null, byte[]>());

        await Assert.ThrowsAsync<ProduceException<Null, byte[]>>(
            () => Sut().Produce("orders", Message(), TestContext.Current.CancellationToken));

        Assert.False(_health.IsUp);
    }

    [Fact]
    public async Task Produce_QueueFull_Rethrows()
    {
        _kafka.ProduceFailure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_QueueFull),
            new DeliveryResult<Null, byte[]>());

        await Assert.ThrowsAsync<ProduceException<Null, byte[]>>(
            () => Sut().Produce("orders", Message(), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Produce_GenericProduceException_Rethrows()
    {
        _kafka.ProduceFailure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_MsgTimedOut),
            new DeliveryResult<Null, byte[]>());

        await Assert.ThrowsAsync<ProduceException<Null, byte[]>>(
            () => Sut().Produce("orders", Message(), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Produce_AnEnvelopeWithoutHostHeaders_StampsTheHost()
    {
        await Sut().Produce("orders", Message(), TestContext.Current.CancellationToken);

        Message<Null, byte[]> produced = Assert.Single(_kafka.Produced).Message;
        Assert.Equal(Environment.MachineName, Deliveries.Header(produced, TransportHeaders.HostMachineName));
        Assert.False(string.IsNullOrWhiteSpace(Deliveries.Header(produced, TransportHeaders.HostAssembly)));
        Assert.False(string.IsNullOrWhiteSpace(Deliveries.Header(produced, TransportHeaders.HostBusVersion)));
    }

    [Fact]
    public async Task Produce_AnEnvelopeStampedByAnotherHost_ReStampsTheHost()
    {
        Message<Null, byte[]> message = Message();
        message.Headers = new Headers { new Header(TransportHeaders.HostMachineName, "another-host"u8.ToArray()) };

        await Sut().Produce("orders", message, TestContext.Current.CancellationToken);

        Message<Null, byte[]> produced = Assert.Single(_kafka.Produced).Message;
        Assert.Equal(Environment.MachineName, Deliveries.Header(produced, TransportHeaders.HostMachineName));
        Assert.Single(produced.Headers, header => header.Key == TransportHeaders.HostMachineName);
    }

    [Fact]
    public async Task Produce_Batch_ProducesEveryPairInOrder()
    {
        List<KeyValuePair<string, Message<Null, byte[]>>> messages
            = new List<KeyValuePair<string, Message<Null, byte[]>>>
        {
            new KeyValuePair<string, Message<Null, byte[]>>("orders", Message("a")),
            new KeyValuePair<string, Message<Null, byte[]>>("payments", Message("b"))
        };

        await Sut().Produce(messages, TestContext.Current.CancellationToken);

        Assert.Equal(new string[] { "orders", "payments" }, _kafka.Produced.Select(produced => produced.Topic));
    }

    [Fact]
    public async Task Produce_AfterDispose_ThrowsObjectDisposedAndEnqueuesNothing()
    {
        KafkaProducer sut = Sut();
        sut.Dispose();

        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => sut.Produce("orders", Message(), TestContext.Current.CancellationToken));

        Assert.Empty(_kafka.Produced);
    }

    [Fact]
    public async Task Dispose_ADeliveryNotAckedYet_FlushesThenFailsIt()
    {
        // the client never completes a delivery after its dispose: the gate fails it, so its caller does not
        // wait for ever.
        _kafka.Pending = true;
        KafkaProducer sut = Sut();
        Task produce = sut.Produce("orders", Message(), TestContext.Current.CancellationToken);

        sut.Dispose();

        ObjectDisposedException exception = await Assert.ThrowsAsync<ObjectDisposedException>(() => produce);
        Assert.Contains("its delivery is unknown", exception.Message);
        Assert.Equal(1, _kafka.TimedFlushes);
        Assert.True(_kafka.Disposed);
    }

    [Fact]
    public async Task Dispose_DuringAFlush_WaitsForItBeforeItDisposesTheClient()
    {
        // the client must not be disposed under an operation that still uses it.
        using ManualResetEventSlim hold = new ManualResetEventSlim(false);
        _kafka.FlushHold = hold;
        KafkaProducer sut = Sut();
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;

        Task flush = Task.Run(() => sut.Flush(cancellationToken), cancellationToken);
        await _kafka.FlushStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        Task dispose = Task.Run(sut.Dispose, cancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);

        Assert.False(dispose.IsCompleted);
        Assert.False(_kafka.Disposed);

        hold.Set();
        await Task.WhenAll(flush, dispose).WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);

        Assert.True(_kafka.Disposed);
        Assert.Equal(1, _kafka.Flushes);
    }

    [Fact]
    public void Flush_AfterDispose_DoesNothing()
    {
        KafkaProducer sut = Sut();
        sut.Dispose();

        sut.Flush(TestContext.Current.CancellationToken);

        Assert.Equal(0, _kafka.Flushes);
    }

    [Fact]
    public void Dispose_Twice_FlushesAndDisposesTheClientOnce()
    {
        KafkaProducer sut = Sut();

        sut.Dispose();
        sut.Dispose();

        Assert.Equal(1, _kafka.TimedFlushes);
        Assert.Equal(1, _kafka.Disposals);
    }

    [Fact]
    public void Dispose_TheFlushFails_StillDisposesTheClient()
    {
        _kafka.FlushFailure = new KafkaException(ErrorCode.Local_Fail);
        KafkaProducer sut = Sut();

        sut.Dispose();

        Assert.True(_kafka.Disposed);
    }

    [Fact]
    public void Handle_AfterDispose_ThrowsObjectDisposed()
    {
        // a handle of a disposed client would crash the process when it is used.
        KafkaProducer sut = Sut();
        sut.Dispose();

        Assert.Throws<ObjectDisposedException>(() => sut.Handle);
        Assert.True(sut.IsDisposed);
    }

    [Fact]
    public async Task Produce_ATokenCanceledBeforeTheEnqueue_EnqueuesNothing()
    {
        using CancellationTokenSource source = new CancellationTokenSource();
        await source.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => Sut().Produce("orders", Message(), source.Token));

        Assert.Empty(_kafka.Produced);
    }

    [Fact]
    public async Task Produce_ATokenCanceledAfterTheEnqueue_StillReportsTheAck()
    {
        // once the client holds the message it is delivered whatever the token says: the task reports the
        // broker's answer, not the cancellation.
        _kafka.Pending = true;
        using CancellationTokenSource source = new CancellationTokenSource();
        Task produce = Sut().Produce("orders", Message(), source.Token);

        await source.CancelAsync();

        Assert.False(produce.IsCompleted);

        _kafka.CompletePending();
        await produce.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.True(_health.IsUp);
    }

    [Fact]
    public async Task Produce_ABatchWithACanceledToken_EnqueuesNone()
    {
        using CancellationTokenSource source = new CancellationTokenSource();
        await source.CancelAsync();
        List<KeyValuePair<string, Message<Null, byte[]>>> messages
            = new List<KeyValuePair<string, Message<Null, byte[]>>>
        {
            new KeyValuePair<string, Message<Null, byte[]>>("orders", Message("a")),
            new KeyValuePair<string, Message<Null, byte[]>>("payments", Message("b"))
        };

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Sut().Produce(messages, source.Token));

        Assert.Empty(_kafka.Produced);
    }

    [Fact]
    public async Task Produce_ABatchWhoseTokenIsCanceledMidway_EnqueuesEveryPair()
    {
        // the token is checked once, for the whole batch: a cancellation in the middle does not leave half
        // of it enqueued.
        using CancellationTokenSource source = new CancellationTokenSource();

        await Sut().Produce(Pairs(source), source.Token);

        Assert.Equal(new string[] { "orders", "payments" }, _kafka.Produced.Select(produced => produced.Topic));

        static IEnumerable<KeyValuePair<string, Message<Null, byte[]>>> Pairs(CancellationTokenSource source)
        {
            yield return new KeyValuePair<string, Message<Null, byte[]>>("orders", Message("a"));
            source.Cancel();
            yield return new KeyValuePair<string, Message<Null, byte[]>>("payments", Message("b"));
        }
    }

    [Fact]
    public async Task Produce_ABatchWithOneFailingPair_ThrowsAndStillProducesTheRest()
    {
        // the pairs are enqueued together and awaited together: one failing pair faults the await
        // (awaiting still means broker-acked for EVERY message), while the other pairs are still
        // produced — a partial batch failure does not roll back nor stop the rest.
        _kafka.ProduceFailure = new ProduceException<Null, byte[]>(
            new Error(ErrorCode.Local_MsgTimedOut),
            new DeliveryResult<Null, byte[]>());
        _kafka.FailingTopics.Add("payments");
        List<KeyValuePair<string, Message<Null, byte[]>>> messages
            = new List<KeyValuePair<string, Message<Null, byte[]>>>
        {
            new KeyValuePair<string, Message<Null, byte[]>>("orders", Message("a")),
            new KeyValuePair<string, Message<Null, byte[]>>("payments", Message("b")),
            new KeyValuePair<string, Message<Null, byte[]>>("shipping", Message("c"))
        };

        await Assert.ThrowsAsync<ProduceException<Null, byte[]>>(
            () => Sut().Produce(messages, TestContext.Current.CancellationToken));

        Assert.Equal(new string[] { "orders", "shipping" }, _kafka.Produced.Select(produced => produced.Topic));
    }
}
