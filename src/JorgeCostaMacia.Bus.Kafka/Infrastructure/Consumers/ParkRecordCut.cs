using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using JorgeCostaMacia.Bus.Domain.Messages;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

/// <summary>
/// Cuts a park record that the broker refuses as too large (<c>message.max.bytes</c>, 1 MB by default): the message
/// text, and the message, source, stack trace and data values of the error and of each inner error, each to a
/// fixed length, with a <c>[truncated, N bytes]</c> marker that gives the size of what was cut. The topic,
/// partition, offset and headers stay whole, so the original can be read again from its topic for as long as the
/// topic keeps it. A record that fits is never cut: only the park that the broker refused is produced again, cut.
/// </summary>
internal static class ParkRecordCut
{
    /// <summary>The characters of the message text kept.</summary>
    public const int MessageLength = 64 * 1024;

    /// <summary>The characters of an error message kept.</summary>
    public const int ErrorMessageLength = 4 * 1024;

    /// <summary>The characters of a stack trace kept.</summary>
    public const int StackTraceLength = 16 * 1024;

    /// <summary>The characters of an error source kept.</summary>
    public const int SourceLength = 1024;

    /// <summary>The bytes of JSON of an error data value kept whole; a larger value is replaced by the
    /// marker.</summary>
    public const int DataValueBytes = 1024;

    /// <summary>Whether a park failed because the record is larger than the broker or the client accepts.</summary>
    /// <param name="exception">The park failure.</param>
    /// <returns><see langword="true"/> when the record is too large.</returns>
    public static bool TooLarge(Exception exception)
        => exception is KafkaException kafka && kafka.Error.Code == ErrorCode.MsgSizeTooLarge;

    /// <summary>Cuts a text to <paramref name="length"/> characters, with the marker of its whole size.</summary>
    /// <param name="text">The text, or <see langword="null"/>.</param>
    /// <param name="length">The characters kept.</param>
    /// <returns>The text when it fits, else its first characters and <c>[truncated, N bytes]</c>.</returns>
    public static string? Text(
        string? text,
        int length
    )
    {
        if (text is null || text.Length <= length)
        {
            return text;
        }

        // a cut between the two halves of a surrogate pair would leave half a character.
        int kept = char.IsHighSurrogate(text[length - 1]) ? length - 1 : length;

        return text[..kept] + Marker(Encoding.UTF8.GetByteCount(text));
    }

    /// <summary>Cuts an error and its inner errors: the message, source and stack trace to their lengths, and each
    /// data value larger than <see cref="DataValueBytes"/> to the marker.</summary>
    /// <param name="error">The error.</param>
    /// <returns>The cut error.</returns>
    public static ErrorInfo Error(ErrorInfo error)
        => new ErrorInfo(
            error.Type,
            Text(error.Message, ErrorMessageLength)!,
            Text(error.Source, SourceLength),
            Text(error.StackTrace, StackTraceLength),
            Data(error.Data),
            error.InnerError is null ? null : Error(error.InnerError));

    /// <summary>The marker that replaces the cut part.</summary>
    /// <param name="bytes">The UTF-8 size of the whole value.</param>
    /// <returns><c>[truncated, N bytes]</c>.</returns>
    public static string Marker(long bytes) => $"[truncated, {bytes} bytes]";

    /// <summary>Replaces each data value whose JSON is larger than <see cref="DataValueBytes"/> by the
    /// marker.</summary>
    /// <param name="data">The error's data.</param>
    /// <returns>The data with the large values replaced.</returns>
    private static ImmutableDictionary<string, object?> Data(ImmutableDictionary<string, object?> data)
    {
        ImmutableDictionary<string, object?> cut = data;

        foreach (KeyValuePair<string, object?> entry in data)
        {
            if (entry.Value is null)
            {
                continue;
            }

            int bytes = JsonSerializer.SerializeToUtf8Bytes(entry.Value, BusSerializer.Options).Length;

            if (bytes > DataValueBytes)
            {
                cut = cut.SetItem(entry.Key, Marker(bytes));
            }
        }

        return cut;
    }
}
