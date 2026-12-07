using JorgeCostaMacia.Bus.Kafka.Infrastructure;
using JorgeCostaMacia.Bus.Kafka.Tests.Support;
using Microsoft.Extensions.Logging.Abstractions;
using KafkaProducer = JorgeCostaMacia.Bus.Kafka.Infrastructure.Producers.Producer;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure;

public sealed class BrokerProbeTests
{
    [Fact]
    public async Task Reaches_AfterTheProducerIsDisposed_ReportsTheBrokersUnreachable()
    {
        // the admin client borrows the producer's handle: a disposed handle is never used.
        KafkaProducer producer = new KafkaProducer(
            new KafkaProducerFake(),
            new BusHealth(),
            NullLogger<KafkaProducer>.Instance);
        producer.Dispose();

        bool reaches = await new BrokerProbe(producer).Reaches(TestContext.Current.CancellationToken);

        Assert.False(reaches);
    }

    [Fact]
    public void Start_AfterDispose_ThrowsObjectDisposedWithoutStartingTheOperation()
    {
        KafkaProducer producer = new KafkaProducer(
            new KafkaProducerFake(),
            new BusHealth(),
            NullLogger<KafkaProducer>.Instance);
        bool started = false;
        producer.Dispose();

        // thrown by the call itself, before any task exists: the operation is never handed a freed handle.
        Exception? exception = Record.Exception(() =>
        {
            _ = producer.Start(() =>
            {
                started = true;

                return Task.FromResult(true);
            });
        });

        Assert.IsType<ObjectDisposedException>(exception);
        Assert.False(started);
    }
}
