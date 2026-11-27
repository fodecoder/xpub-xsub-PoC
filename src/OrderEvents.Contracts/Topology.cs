namespace OrderEvents.Contracts;

/// <summary>
/// Broker object names. Shared by provisioning, publisher and consumers so that names
/// never drift. Changing a value here is a breaking change for installed systems.
/// </summary>
public static class Topology
{
    public const string VirtualHost = "orderevents";

    /// <summary>Fanout exchange: every bound queue gets a copy of every event.</summary>
    public const string Exchange = "orderevents";

    /// <summary>Dead-letter exchange (direct). Routing key = consumer name.</summary>
    public const string DeadLetterExchange = "orderevents.dlx";

    public const string PublisherUser = "orderevents-publisher";
    public const string AdminUser = "orderevents-admin";

    public static string QueueFor(string consumer) => "orderevents." + Validate(consumer);

    public static string DeadLetterQueueFor(string consumer) => "orderevents." + Validate(consumer) + ".dlq";

    public static string UserFor(string consumer) => "orderevents-" + Validate(consumer);

    public static bool IsValidConsumerName(string? consumer) =>
        !string.IsNullOrEmpty(consumer) && consumer.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '-');

    private static string Validate(string consumer) =>
        IsValidConsumerName(consumer)
            ? consumer
            : throw new ArgumentException($"Consumer name '{consumer}' must match [a-z0-9-]+.", nameof(consumer));
}

/// <summary>Known consumers. Adding a consumer: see README "Come aggiungere un consumer".</summary>
public static class ConsumerNames
{
    public const string Billing = "billing";
    public const string Shipping = "shipping";
    public const string Audit = "audit";

    public static readonly IReadOnlyList<string> All = [Billing, Shipping, Audit];
}

/// <summary>AMQP header names used by this solution.</summary>
public static class MessageHeaders
{
    /// <summary>Name of the component that published the message (diagnostics only).</summary>
    public const string Producer = "x-orderevents-producer";

    /// <summary>Set by RabbitMQ on quorum queues: number of previous unsuccessful deliveries.</summary>
    public const string DeliveryCount = "x-delivery-count";
}
