using System.Collections.Immutable;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Domain.Messages;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Infrastructure.Consumers;

public sealed class ParkRecordCutTests
{
    [Fact]
    public void Text_AShortText_IsKeptWhole()
    {
        Assert.Equal("short", ParkRecordCut.Text("short", 10));
        Assert.Null(ParkRecordCut.Text(null, 10));
    }

    [Fact]
    public void Text_ALongText_KeepsItsFirstCharactersAndTheMarkerOfItsWholeSize()
    {
        string cut = ParkRecordCut.Text(new string('x', 25), 10)!;

        Assert.Equal(new string('x', 10) + "[truncated, 25 bytes]", cut);
    }

    [Fact]
    public void Text_ACutInASurrogatePair_KeepsNoHalfCharacter()
    {
        // "😀" is two chars and four UTF-8 bytes: a cut at 2 chars would split the second emoji.
        string cut = ParkRecordCut.Text("a😀😀", 2)!;

        Assert.Equal("a[truncated, 9 bytes]", cut);
    }

    [Fact]
    public void Error_ALargeError_CutsEachTextAndEachLargeDataValueOfTheChain()
    {
        ErrorInfo inner = new ErrorInfo(
            "Inner",
            new string('i', ParkRecordCut.ErrorMessageLength + 1),
            null,
            null,
            ImmutableDictionary<string, object?>.Empty,
            null);
        ErrorInfo error = new ErrorInfo(
            "Outer",
            new string('m', ParkRecordCut.ErrorMessageLength + 10),
            new string('s', ParkRecordCut.SourceLength + 1),
            new string('t', ParkRecordCut.StackTraceLength + 1),
            ImmutableDictionary<string, object?>.Empty
                .Add("small", JsonSerializer.SerializeToElement("value"))
                .Add("large", JsonSerializer.SerializeToElement(new string('d', ParkRecordCut.DataValueBytes)))
                .Add("none", null),
            inner);

        ErrorInfo cut = ParkRecordCut.Error(error);

        Assert.Equal("Outer", cut.Type);
        Assert.Equal(
            new string('m', ParkRecordCut.ErrorMessageLength)
                + $"[truncated, {ParkRecordCut.ErrorMessageLength + 10} bytes]",
            cut.Message);
        Assert.EndsWith($"[truncated, {ParkRecordCut.SourceLength + 1} bytes]", cut.Source);
        Assert.EndsWith($"[truncated, {ParkRecordCut.StackTraceLength + 1} bytes]", cut.StackTrace);
        Assert.Equal("value", ((JsonElement)cut.Data["small"]!).GetString());
        Assert.Equal($"[truncated, {ParkRecordCut.DataValueBytes + 2} bytes]", cut.Data["large"]);
        Assert.Null(cut.Data["none"]);
        Assert.EndsWith($"[truncated, {ParkRecordCut.ErrorMessageLength + 1} bytes]", cut.InnerError!.Message);
    }

    [Fact]
    public void TooLarge_OnlyTheMessageSizeError_IsTooLarge()
    {
        Assert.True(ParkRecordCut.TooLarge(Failure(ErrorCode.MsgSizeTooLarge)));
        Assert.False(ParkRecordCut.TooLarge(Failure(ErrorCode.Local_MsgTimedOut)));
        Assert.False(ParkRecordCut.TooLarge(new InvalidOperationException()));
    }

    private static ProduceException<Null, byte[]> Failure(ErrorCode code)
        => new ProduceException<Null, byte[]>(new Error(code), new DeliveryResult<Null, byte[]>());
}
