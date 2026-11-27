namespace OrderEvents.Contracts;

/// <summary>
/// Values of the AMQP "type" property. Versioned so that a breaking schema change
/// becomes a new type instead of silently breaking existing consumers.
/// </summary>
public static class EventTypes
{
    public const string OrderCreated = "orderevents.order-created.v1";
    public const string OrderCancelled = "orderevents.order-cancelled.v1";

    private static readonly Dictionary<string, Type> ByName = new(StringComparer.Ordinal)
    {
        [OrderCreated] = typeof(OrderCreated),
        [OrderCancelled] = typeof(OrderCancelled),
    };

    private static readonly Dictionary<Type, string> ByType = ByName.ToDictionary(kv => kv.Value, kv => kv.Key);

    public static IReadOnlyCollection<string> All => ByName.Keys;

    public static bool TryGetClrType(string? eventType, out Type clrType)
    {
        clrType = typeof(object);
        if (eventType is null || !ByName.TryGetValue(eventType, out var found))
        {
            return false;
        }

        clrType = found;
        return true;
    }

    public static string For<TEvent>() where TEvent : IOrderEvent => For(typeof(TEvent));

    public static string For(Type eventClrType) =>
        ByType.TryGetValue(eventClrType, out var name)
            ? name
            : throw new ArgumentException($"Type {eventClrType.FullName} is not a registered order event.", nameof(eventClrType));
}
