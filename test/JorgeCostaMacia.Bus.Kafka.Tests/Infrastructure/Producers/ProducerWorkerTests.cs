using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.Logging.Abstractions;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Producers;

public sealed class ProducerWorkerTests
{
    private readonly KafkaProducerFake _kafka = new KafkaProducerFake();

    private readonly Producer _producer;

    public ProducerWorkerTests()
    {
        _producer = new Producer(_kafka, new BusHealth(), NullLogger<Producer>.Instance);
    }

    private ProducerWorker Sut() => new ProducerWorker(_producer, NullLogger<ProducerWorker>.Instance);

    [Fact]
    public async Task StopAsync_AHealthyProducer_FlushesIt()
    {
        await Sut().StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(1, _kafka.Flushes);
    }

    [Fact]
    public async Task StopAsync_FlushInterrupted_IsSwallowed()
    {
        _kafka.FlushFailure = new OperationCanceledException();

        await Sut().StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(1, _kafka.Flushes);
    }

    [Fact]
    public async Task StopAsync_FlushFails_IsSwallowed()
    {
        // a flush failure at shutdown is logged, never thrown — failing the host's stop would not
        // save the queued messages anyway.
        _kafka.FlushFailure = new InvalidOperationException("boom");

        await Sut().StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(1, _kafka.Flushes);
    }

    [Fact]
    public async Task StopAsync_AfterTheProducerIsDisposed_DoesNotFlush()
    {
        // the container disposed the producer first: its dispose already flushed, and the client is gone.
        _producer.Dispose();

        await Sut().StopAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, _kafka.Flushes);
    }

    [Fact]
    public async Task StartAsync_OnAnIdleProducer_NeitherProducesNorFlushes()
    {
        await Sut().StartAsync(TestContext.Current.CancellationToken);

        Assert.Empty(_kafka.Produced);
        Assert.Equal(0, _kafka.Flushes);
    }
}
