using System.Globalization;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.Provisioning.Model;

internal sealed record ExchangeSpec(string Name, string Type, bool Durable = true, bool AutoDelete = false, bool Internal = false);

/// <summary>
/// Desired queue. Arguments come from Messaging's <see cref="TopologyArguments"/> (the single
/// definition shared with publisher and consumers); a mismatch would make the consumers' own
/// idempotent declarations fail with PRECONDITION_FAILED (406).
/// </summary>
internal sealed record QueueSpec(string Name, string Consumer, bool IsDeadLetterQueue, IReadOnlyDictionary<string, object?> Arguments)
{
    /// <summary>Arguments rendered as invariant strings, the form used to compare with the broker.</summary>
    public IReadOnlyDictionary<string, string> CanonicalArguments =>
        Arguments.ToDictionary(kv => kv.Key, kv => TopologyDefinition.Canonical(kv.Value), StringComparer.Ordinal);
}

internal sealed record BindingSpec(string Exchange, string Queue, string RoutingKey);

/// <summary>Provisioning view of the topology. Every value is delegated to Contracts/Messaging.</summary>
internal static class TopologyDefinition
{
    public static IReadOnlyList<ExchangeSpec> Exchanges { get; } =
    [
        new(Topology.Exchange, TopologyArguments.ExchangeType),
        new(Topology.DeadLetterExchange, TopologyArguments.DeadLetterExchangeType),
    ];

    public static QueueSpec MainQueue(string consumer) =>
        new(Topology.QueueFor(consumer), consumer, IsDeadLetterQueue: false, TopologyArguments.ForQueue(consumer));

    public static QueueSpec DeadLetterQueue(string consumer) =>
        new(Topology.DeadLetterQueueFor(consumer), consumer, IsDeadLetterQueue: true, TopologyArguments.ForDeadLetterQueue(consumer));

    public static IReadOnlyList<BindingSpec> Bindings(string consumer) =>
    [
        new(Topology.Exchange, Topology.QueueFor(consumer), TopologyArguments.FanoutRoutingKey),
        new(Topology.DeadLetterExchange, Topology.DeadLetterQueueFor(consumer), TopologyArguments.DeadLetterRoutingKeyFor(consumer)),
    ];

    public static string Canonical(object? value) => value switch
    {
        null => string.Empty,
        string s => s,
        bool b => b ? "true" : "false",
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString() ?? string.Empty,
    };

    /// <summary>
    /// Recognises "orderevents.&lt;consumer&gt;" main queues on the broker so that
    /// --remove-unselected also finds consumers added after this build.
    /// </summary>
    public static bool TryGetConsumerFromQueue(string queueName, out string consumer)
    {
        consumer = string.Empty;
        const string prefix = "orderevents.";
        if (!queueName.StartsWith(prefix, StringComparison.Ordinal) || queueName.EndsWith(".dlq", StringComparison.Ordinal))
        {
            return false;
        }

        var candidate = queueName[prefix.Length..];
        if (candidate == "dlx" || !Topology.IsValidConsumerName(candidate))
        {
            return false;
        }

        consumer = candidate;
        return true;
    }
}
