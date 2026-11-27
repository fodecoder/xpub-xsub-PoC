using System.Text.RegularExpressions;
using OrderEvents.Contracts;

namespace OrderEvents.Provisioning.Model;

/// <summary>RabbitMQ per-vhost permission triple (regular expressions).</summary>
internal sealed record Permission(string Configure, string Write, string Read)
{
    public static Permission Full { get; } = new(".*", ".*", ".*");
}

/// <summary>
/// Least-privilege permissions, derived from the operation table in
/// https://www.rabbitmq.com/docs/access-control (accessed 2026-11-26). Rationale in docs/adr/0003.
/// All patterns are anchored: RabbitMQ uses unanchored matching, so "orderevents" alone would
/// also match "orderevents.billing".
/// </summary>
internal static class PermissionRules
{
    /// <summary>Matches nothing (the documented "deny" pattern).</summary>
    public const string Nothing = "^$";

    /// <summary>
    /// Publisher: basic.publish needs write on the exchange, nothing else.
    /// No configure: if the exchange is missing the publish must fail loudly (404 channel error,
    /// surfaced by publisher confirms) instead of auto-creating an unbound fanout exchange that
    /// would silently drop every event. Passive exchange.declare is allowed by write on 4.3.1+.
    /// </summary>
    public static Permission Publisher() =>
        new(Nothing, Anchor(Topology.Exchange), Nothing);

    /// <summary>
    /// Consumer: may (re)declare and bind only its own queue and DLQ (self-healing topology at
    /// start-up, TopologyDeclarer) and consume only from its own queues. Dead-lettering is done by
    /// the broker (reject without requeue); the consumer never publishes to the DLX.
    /// configure: own queue + DLQ (queue.declare).
    /// write: own queue + DLQ (queue.bind destination) and the DLX, because the access-control
    ///        table requires write on the DLX exchange for "queue.declare (with DLX)".
    /// read: own queue + DLQ (basic.consume, queue.declare with DLX) and both exchanges
    ///       (queue.bind source).
    /// Residual risk (docs/adr/0003): write on the DLX also allows basic.publish to it, so a
    /// compromised consumer could put messages into another consumer's DLQ via its routing key.
    /// </summary>
    public static Permission Consumer(string consumer)
    {
        var queue = Regex.Escape(Topology.QueueFor(consumer));
        var dlx = Regex.Escape(Topology.DeadLetterExchange);
        var exchange = Regex.Escape(Topology.Exchange);
        var ownQueues = "^" + queue + @"(\.dlq)?$";
        return new Permission(
            Configure: ownQueues,
            Write: ownQueues + "|^" + dlx + "$",
            Read: ownQueues + "|^" + exchange + "$|^" + dlx + "$");
    }

    /// <summary>The provisioning admin needs everything inside the vhost (HTTP API declares are permission checked).</summary>
    public static Permission Admin() => Permission.Full;

    private static string Anchor(string name) => "^" + Regex.Escape(name) + "$";
}
