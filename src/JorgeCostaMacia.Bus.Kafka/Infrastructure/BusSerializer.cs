using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using JorgeCostaMacia.Bus.Kafka.Infrastructure.Consumers;

namespace JorgeCostaMacia.Bus.Kafka.Infrastructure;

/// <summary>
/// The bus's wire format: every message body is serialized and deserialized with .NET's Web
/// defaults — camelCase property names, case-insensitive reads — shared by every produce and
/// consume site so the format stays symmetric end to end. Dictionary keys are user data and travel
/// untouched (a key policy would rewrite them on write with no reverse mapping on read).
/// </summary>
internal static class BusSerializer
{
    /// <summary>The options every body serialization uses — .NET's Web defaults (camelCase).</summary>
    public static readonly JsonSerializerOptions Options = new JsonSerializerOptions(JsonSerializerDefaults.Web);

    /// <summary>The name of a parked error record's message property, as <see cref="Options"/> writes it.</summary>
    private const string ErrorMessageProperty = "message";

    /// <summary>
    /// Serializes a parked error record with its <c>message</c> as the JSON that arrived, so a field this consumer
    /// does not know stays in the record — the same shape, the typed message replaced by the original. A record
    /// built without the arrived bytes keeps the typed message.
    /// </summary>
    /// <typeparam name="TRecord">The error record type.</typeparam>
    /// <param name="record">The error record.</param>
    /// <param name="arrived">The bytes that arrived, or <see langword="null"/>.</param>
    /// <returns>The record's UTF-8 JSON.</returns>
    public static byte[] SerializeErrorRecord<TRecord>(
        TRecord record,
        byte[]? arrived
    )
    {
        if (arrived is null || arrived.Length == 0)
        {
            return JsonSerializer.SerializeToUtf8Bytes(record, Options);
        }

        JsonObject node = JsonSerializer.SerializeToNode(record, Options)!.AsObject();

        node[ErrorMessageProperty] = JsonNode.Parse(arrived);

        return JsonSerializer.SerializeToUtf8Bytes(node, Options);
    }

    /// <summary>
    /// Serializes a parked error record that the broker refused as too large, cut: its <c>message</c> stays the JSON
    /// that arrived when that fits in <paramref name="messageLength"/> characters, and is else its text cut, as a
    /// JSON string that ends with the <c>[truncated, N bytes]</c> marker. The caller cuts the error.
    /// </summary>
    /// <typeparam name="TRecord">The error record type.</typeparam>
    /// <param name="record">The error record, its error already cut.</param>
    /// <param name="arrived">The bytes that arrived, or <see langword="null"/>.</param>
    /// <param name="messageLength">The characters of the message text kept.</param>
    /// <returns>The record's UTF-8 JSON.</returns>
    public static byte[] SerializeCutErrorRecord<TRecord>(
        TRecord record,
        byte[]? arrived,
        int messageLength
    )
    {
        JsonObject node = JsonSerializer.SerializeToNode(record, Options)!.AsObject();

        string text = arrived is null || arrived.Length == 0
            ? node[ErrorMessageProperty]?.ToJsonString(Options) ?? string.Empty
            : Encoding.UTF8.GetString(arrived);

        if (text.Length > messageLength)
        {
            node[ErrorMessageProperty] = JsonValue.Create(ParkRecordCut.Text(text, messageLength));
        }
        else if (arrived is not null && arrived.Length > 0)
        {
            node[ErrorMessageProperty] = JsonNode.Parse(arrived);
        }

        return JsonSerializer.SerializeToUtf8Bytes(node, Options);
    }
}
