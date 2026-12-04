using System.Collections.Immutable;
using System.Text;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Domain;

public sealed class TransportTests
{
    private static Transport CreateSut(Headers headers)
        => new Transport(
            headers.ToImmutableList(),
            "orders",
            new Partition(1),
            new Offset(10),
            null,
            new Timestamp(DateTime.UtcNow));

    [Fact]
    public void Create_FromConsumeResult_MapsTheDelivery()
    {
        ConsumeResult<Ignore, byte[]> result = new ConsumeResult<Ignore, byte[]>()
        {
            TopicPartitionOffset = new TopicPartitionOffset("orders", new Partition(3), new Offset(42)),
            Message = new Message<Ignore, byte[]>
            {
                Value = Array.Empty<byte>(),
                Headers = new Headers { { "key", "value"u8.ToArray() } }
            }
        };

        Transport transport = Transport.Create(result);

        Assert.Equal("orders", transport.Topic);
        Assert.Equal(3, transport.Partition.Value);
        Assert.Equal(42, transport.Offset.Value);
        Assert.Single(transport.Headers);
    }

    [Fact]
    public void GetHeaderGuid_SixteenRawBytes_RoundTrips()
    {
        Guid value = Guid.NewGuid();

        Assert.Equal(value, CreateSut(new Headers { new Header("id", value.ToByteArray()) }).GetHeaderGuid("id"));
    }

    [Fact]
    public void GetHeaderGuid_WrongLength_Throws()
        => Assert.Throws<InvalidCastException>(
            () => CreateSut(new Headers { new Header("id", new byte[] { 1, 2, 3 }) }).GetHeaderGuid("id"));

    [Fact]
    public void GetHeaderString_AMissingKey_Throws()
        => Assert.Throws<KeyNotFoundException>(() => CreateSut(new Headers()).GetHeaderString("missing"));

    [Fact]
    public void GetHeaderString_ADuplicatedKey_ReturnsTheLastValue()
        => Assert.Equal(
            "second",
            CreateSut(new Headers { new Header("key", "first"u8.ToArray()), new Header("key", "second"u8.ToArray()) })
                .GetHeaderString("key"));

    [Fact]
    public void GetHeaderStringOrDefault_AnAbsentKey_ReturnsNull()
    {
        Transport transport = CreateSut(new Headers { new Header("present", "value"u8.ToArray()) });

        Assert.Equal("value", transport.GetHeaderStringOrDefault("present"));
        Assert.Null(transport.GetHeaderStringOrDefault("absent"));
    }

    [Fact]
    public void GetHeaderDateTime_RoundTripFormat_ParsesAsUtc()
    {
        DateTime value = new DateTime(2026, 7, 3, 12, 30, 45, DateTimeKind.Utc);

        DateTime parsed = CreateSut(new Headers { new Header("at", Encoding.UTF8.GetBytes(value.ToString("O"))) })
            .GetHeaderDateTime("at");

        Assert.Equal(value, parsed);
        Assert.Equal(DateTimeKind.Utc, parsed.Kind);
    }

    [Fact]
    public void GetHeaderDateTime_InvalidText_Throws()
        => Assert.Throws<InvalidCastException>(
            () => CreateSut(new Headers { new Header("at", "nope"u8.ToArray()) }).GetHeaderDateTime("at"));

    [Fact]
    public void GetHeaderStringList_ACommaSeparatedList_TrimsAndSkipsEmptyEntries()
        => Assert.Equal(
            new string[] { "a", "b", "c" },
            CreateSut(new Headers { new Header("list", " a, b ,,c "u8.ToArray()) }).GetHeaderStringList("list"));

    [Fact]
    public void GetHeaderInt_Digits_ParsesThem()
        => Assert.Equal(7, CreateSut(new Headers { new Header("count", "7"u8.ToArray()) }).GetHeaderInt("count"));

    [Fact]
    public void GetHeaderInt_InvalidText_Throws()
        => Assert.Throws<InvalidCastException>(
            () => CreateSut(new Headers { new Header("count", "nope"u8.ToArray()) }).GetHeaderInt("count"));

    [Fact]
    public void DecodeHeaders_AGuidAndDuplicatedTextHeaders_RendersThemInOrderWithDuplicates()
    {
        Guid id = Guid.NewGuid();
        Transport transport = CreateSut(new Headers
        {
            new Header(TransportHeaders.AggregateId, id.ToByteArray()),
            new Header("custom", "value"u8.ToArray()),
            new Header("custom", "again"u8.ToArray())
        });

        ImmutableList<KeyValuePair<string, string>> decoded = transport.DecodeHeaders();

        Assert.Equal(3, decoded.Count);
        Assert.Equal(new KeyValuePair<string, string>(TransportHeaders.AggregateId, id.ToString()), decoded[0]);
        Assert.Equal(new KeyValuePair<string, string>("custom", "value"), decoded[1]);
        Assert.Equal(new KeyValuePair<string, string>("custom", "again"), decoded[2]);
    }

    [Fact]
    public void CloneHeaders_ACopyMutated_LeavesTheOriginalBytesIntact()
    {
        byte[] original = "value"u8.ToArray();
        Transport transport = CreateSut(new Headers { new Header("key", original) });

        Headers cloned = transport.CloneHeaders();
        cloned.TryGetLastBytes("key", out byte[] copy);
        copy[0] = 0;

        Assert.Equal("value"u8.ToArray(), original);
        Assert.Equal("value", transport.GetHeaderString("key"));
    }

    [Fact]
    public void CloneHeaders_AHeaderWithoutAValue_CopiesItWithoutAValue()
    {
        Transport transport = CreateSut(new Headers { new Header("key", null) });

        Headers cloned = transport.CloneHeaders();

        Assert.Null(Assert.Single(cloned).GetValueBytes());
    }

    [Fact]
    public void DecodeHeaders_AHeaderWithoutAValue_RendersAnEmptyText()
    {
        Transport transport = CreateSut(new Headers { new Header(TransportHeaders.MessageId, null) });

        Assert.Equal(
            new KeyValuePair<string, string>(TransportHeaders.MessageId, string.Empty),
            Assert.Single(transport.DecodeHeaders()));
    }

    [Fact]
    public void GetHeader_AHeaderWithoutAValue_ReturnsEmptyBytes()
        => Assert.Empty(CreateSut(new Headers { new Header("key", null) }).GetHeader("key"));

    [Fact]
    public void GetHeaderStringList_AHeaderWithoutAValue_ReturnsAnEmptyList()
        // the event filter reads such a header as no filter: the subscriber's context must read it the same way.
        => Assert.Empty(
            CreateSut(new Headers { new Header(TransportHeaders.AggregateConsumers, null) })
                .GetHeaderStringList(TransportHeaders.AggregateConsumers));
}
