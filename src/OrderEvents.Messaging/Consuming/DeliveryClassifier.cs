using System.Globalization;
using System.Text;
using System.Text.Json;
using OrderEvents.Contracts;

namespace OrderEvents.Messaging;

/// <summary>A delivery that passed validation.</summary>
public sealed record IncomingEvent(
    string MessageId,
    string? CorrelationId,
    string EventType,
    IOrderEvent Event,
    long DeliveryCount,
    DateTimeOffset? Timestamp);

/// <summary>Result of <see cref="DeliveryClassifier.Classify"/>: either an event or a poison reason.</summary>
public sealed record DeliveryClassification(IncomingEvent? Event, string? PoisonReason)
{
    public bool IsPoison => Event is null;
}

/// <summary>
/// Decides, before any handler runs, whether a delivery can ever be processed. Poison messages
/// (no MessageId, unknown type, malformed body) are rejected to the DLQ at once: retrying them
/// only delays the queue.
/// </summary>
public static class DeliveryClassifier
{
    public static DeliveryClassification Classify(
        string? messageId,
        string? correlationId,
        string? eventType,
        ReadOnlySpan<byte> body,
        IDictionary<string, object?>? headers,
        long? amqpTimestampSeconds)
    {
        if (string.IsNullOrWhiteSpace(messageId))
        {
            return Poison("Missing MessageId: the message cannot be deduplicated.");
        }

        if (!EventTypes.TryGetClrType(eventType, out var clrType))
        {
            return Poison("Unknown event type '" + (eventType ?? "<null>") + "'.");
        }

        IOrderEvent orderEvent;
        try
        {
            orderEvent = EventJson.Deserialize(body, clrType);
        }
        catch (JsonException ex)
        {
            return Poison("Malformed JSON body: " + ex.Message);
        }

        var timestamp = amqpTimestampSeconds is > 0 and var seconds
            ? DateTimeOffset.FromUnixTimeSeconds(seconds)
            : (DateTimeOffset?)null;

        return new DeliveryClassification(
            new IncomingEvent(messageId, correlationId, eventType!, orderEvent, DeliveryCount(headers), timestamp),
            null);
    }

    /// <summary>Reads x-delivery-count (absent on the first delivery; integer type varies).</summary>
    public static long DeliveryCount(IDictionary<string, object?>? headers)
    {
        if (headers is null || !headers.TryGetValue(MessageHeaders.DeliveryCount, out var value) || value is null)
        {
            return 0;
        }

        return value switch
        {
            byte[] bytes when long.TryParse(Encoding.UTF8.GetString(bytes), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) => parsed,
            byte[] => 0,
            IConvertible convertible => convertible.ToInt64(CultureInfo.InvariantCulture),
            _ => 0,
        };
    }

    private static DeliveryClassification Poison(string reason) => new(null, reason);
}
