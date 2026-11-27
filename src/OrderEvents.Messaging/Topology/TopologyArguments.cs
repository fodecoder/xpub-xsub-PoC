using OrderEvents.Contracts;

namespace OrderEvents.Messaging;

/// <summary>
/// The single definition of exchange types and queue arguments. Provisioning (AMQP or HTTP API)
/// and consumers MUST declare with exactly these values: RabbitMQ rejects a re-declaration with
/// different arguments with PRECONDITION_FAILED (406). Rationale in docs/adr/0002.
/// </summary>
public static class TopologyArguments
{
    public const string ExchangeType = "fanout";
    public const string DeadLetterExchangeType = "direct";

    /// <summary>The fanout exchange ignores routing keys; bindings and publishes use the empty key.</summary>
    public const string FanoutRoutingKey = "";

    public const string QueueType = "quorum";

    /// <summary>
    /// Broker-side delivery limit of the consumer queues. Equal to the RabbitMQ 4.x default, set
    /// explicitly so a future default change does not alter behaviour. Handler exceptions never reach it
    /// (the consumer retries in process, then rejects to the DLQ). It counts deliveries that ended with
    /// the channel or connection going away while the message was unacked: process crashes, kills,
    /// stops that overrun the shutdown timeout. Every unacked message on that channel is counted, not
    /// only the one being handled, so a message that crashes the process repeatedly also pushes up to
    /// PrefetchCount-1 innocent prefetched messages towards this limit and into the DLQ (no loss, but a
    /// manual republish). Crash-prone handlers should run with Consumer:PrefetchCount=1 (docs/adr/0010).
    /// </summary>
    public const int DeliveryLimit = 20;

    /// <summary>Delivery limit of dead-letter queues: disabled, because a DLQ has no DLX and the
    /// broker would otherwise silently drop a message inspected/requeued too many times.</summary>
    public const int DeadLetterQueueDeliveryLimit = -1;

    public const string DeadLetterStrategy = "at-least-once";

    /// <summary>Required by at-least-once dead-lettering. No max-length is set, so publishers are
    /// never rejected because of it (see ADR 0002).</summary>
    public const string Overflow = "reject-publish";

    public static class Keys
    {
        public const string QueueType = "x-queue-type";
        public const string DeadLetterExchange = "x-dead-letter-exchange";
        public const string DeadLetterRoutingKey = "x-dead-letter-routing-key";
        public const string DeliveryLimit = "x-delivery-limit";
        public const string DeadLetterStrategy = "x-dead-letter-strategy";
        public const string Overflow = "x-overflow";
    }

    /// <summary>Arguments of <c>orderevents.&lt;consumer&gt;</c>. A new instance per call: callers may mutate it.</summary>
    public static Dictionary<string, object?> ForQueue(string consumer) => new(StringComparer.Ordinal)
    {
        [Keys.QueueType] = QueueType,
        [Keys.DeadLetterExchange] = Contracts.Topology.DeadLetterExchange,
        [Keys.DeadLetterRoutingKey] = DeadLetterRoutingKeyFor(consumer),
        [Keys.DeliveryLimit] = DeliveryLimit,
        [Keys.DeadLetterStrategy] = DeadLetterStrategy,
        [Keys.Overflow] = Overflow,
    };

    /// <summary>Arguments of <c>orderevents.&lt;consumer&gt;.dlq</c>.</summary>
    public static Dictionary<string, object?> ForDeadLetterQueue(string consumer)
    {
        // Validates the name even though it is not part of the arguments.
        _ = Contracts.Topology.DeadLetterQueueFor(consumer);
        return new(StringComparer.Ordinal)
        {
            [Keys.QueueType] = QueueType,
            [Keys.DeliveryLimit] = DeadLetterQueueDeliveryLimit,
        };
    }

    /// <summary>Routing key used by the DLX to reach the consumer's DLQ.</summary>
    public static string DeadLetterRoutingKeyFor(string consumer) =>
        Contracts.Topology.IsValidConsumerName(consumer)
            ? consumer
            : throw new ArgumentException($"Consumer name '{consumer}' must match [a-z0-9-]+.", nameof(consumer));
}
