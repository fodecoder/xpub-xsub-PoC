using System.Text.Json;
using System.Text.Json.Serialization;

namespace OrderEvents.Contracts;

/// <summary>Wire format of every event body: UTF-8 JSON, camelCase, source generated.</summary>
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(OrderCreated))]
[JsonSerializable(typeof(OrderCancelled))]
public sealed partial class EventJsonContext : JsonSerializerContext;

public static class EventJson
{
    public const string ContentType = "application/json";
    public const string ContentEncoding = "utf-8";

    public static byte[] Serialize(IOrderEvent orderEvent)
    {
        ArgumentNullException.ThrowIfNull(orderEvent);
        return JsonSerializer.SerializeToUtf8Bytes(orderEvent, orderEvent.GetType(), EventJsonContext.Default);
    }

    /// <exception cref="JsonException">The body is not valid JSON for <paramref name="clrType"/>.</exception>
    public static IOrderEvent Deserialize(ReadOnlySpan<byte> body, Type clrType) =>
        JsonSerializer.Deserialize(body, clrType, EventJsonContext.Default) as IOrderEvent
        ?? throw new JsonException($"Body deserialized to null for {clrType.Name}.");
}
