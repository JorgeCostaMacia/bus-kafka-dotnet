using System.Text;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Kafka.Domain;

namespace JorgeCostaMacia.Bus.Kafka.Tests.Domain;

public sealed class TransportHeadersTests
{
    private sealed class Failure<T> : Exception;

    private static string Text(
        Headers headers,
        string key
    ) => Encoding.UTF8.GetString(headers.GetLastBytes(key));

    [Fact]
    public void StampError_AShortMessage_StampsItWhole()
    {
        Headers headers = new Headers();

        TransportHeaders.StampError(headers, new InvalidOperationException("boom"), "orders.handler");

        Assert.Equal("boom", Text(headers, TransportHeaders.ErrorMessage));
        Assert.Equal(typeof(InvalidOperationException).ToString(), Text(headers, TransportHeaders.ErrorType));
        Assert.Equal("orders.handler", Text(headers, TransportHeaders.ErrorGroupId));
    }

    [Fact]
    public void StampError_AMessageOverTheLimit_CutsItAndSaysHowLongItWas()
    {
        // a stack of validation errors must not fill the broker's message size limit with one header.
        Headers headers = new Headers();

        TransportHeaders.StampError(headers, new InvalidOperationException(new string('x', 5000)), "orders.handler");

        Assert.Equal(
            new string('x', TransportHeaders.MaxErrorMessageLength) + "…[truncated, 5000 chars]",
            Text(headers, TransportHeaders.ErrorMessage));
    }

    [Fact]
    public void StampError_ACutInsideASurrogatePair_KeepsThePairOut()
    {
        // half of a pair is not valid text: the cut moves one character back.
        string message = new string('x', TransportHeaders.MaxErrorMessageLength - 1) + "😀" + new string('x', 10);
        Headers headers = new Headers();

        TransportHeaders.StampError(headers, new InvalidOperationException(message), "orders.handler");

        Assert.Equal(
            new string('x', TransportHeaders.MaxErrorMessageLength - 1) + $"…[truncated, {message.Length} chars]",
            Text(headers, TransportHeaders.ErrorMessage));
    }

    [Fact]
    public void StampError_TwiceOnTheSameHeaders_KeepsOneValuePerKey()
    {
        // a retried delivery fails again: the second failure replaces the first, it does not add to it.
        Headers headers = new Headers();

        TransportHeaders.StampError(headers, new InvalidOperationException("first"), "orders.handler");
        TransportHeaders.StampError(headers, new ArgumentException("second"), "orders.handler");

        Assert.Single(headers, header => header.Key == TransportHeaders.ErrorMessage);
        Assert.Single(headers, header => header.Key == TransportHeaders.ErrorType);
        Assert.Equal("second", Text(headers, TransportHeaders.ErrorMessage));
        Assert.Equal(typeof(ArgumentException).ToString(), Text(headers, TransportHeaders.ErrorType));
    }

    [Fact]
    public void StampError_AGenericExceptionType_StampsItsReadableName()
    {
        // FullName would carry the assembly-qualified name of every type argument.
        Headers headers = new Headers();

        TransportHeaders.StampError(headers, new Failure<int>(), "orders.handler");

        string type = Text(headers, TransportHeaders.ErrorType);
        Assert.Equal(typeof(Failure<int>).ToString(), type);
        Assert.DoesNotContain("Version=", type);
    }

    [Fact]
    public void StripError_AStampedEnvelope_RemovesOnlyTheErrorHeaders()
    {
        Headers headers = new Headers() { { "foreign", "kept"u8.ToArray() } };
        TransportHeaders.StampError(headers, new InvalidOperationException("boom"), "orders.handler");

        TransportHeaders.StripError(headers);

        Assert.Equal("foreign", Assert.Single(headers).Key);
    }
}
