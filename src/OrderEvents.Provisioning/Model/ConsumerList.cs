using OrderEvents.Contracts;

namespace OrderEvents.Provisioning.Model;

internal static class ConsumerList
{
    /// <summary>
    /// Parses "billing,shipping;audit" (comma, semicolon or whitespace separated, case
    /// insensitive, duplicates ignored). An empty value means "no consumers", which is valid:
    /// the MSI may install only the publisher.
    /// </summary>
    public static IReadOnlyList<string> Parse(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return [];
        }

        var result = new List<string>();
        foreach (var token in raw.Split([',', ';', ' ', '\t'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var name = token.ToLowerInvariant();
            if (!Topology.IsValidConsumerName(name))
            {
                throw ProvisioningException.InvalidArguments(
                    $"Consumer name '{token}' is not valid.",
                    "Use lowercase letters, digits and '-' only, for example: --consumers billing,shipping,audit");
            }

            if (!result.Contains(name, StringComparer.Ordinal))
            {
                result.Add(name);
            }
        }

        return result;
    }

    /// <summary>Consumers that must be removed: known (built-in or found on the broker) but not selected.</summary>
    public static IReadOnlyList<string> Unselected(IEnumerable<string> selected, IEnumerable<string> discoveredOnBroker)
    {
        var keep = new HashSet<string>(selected, StringComparer.Ordinal);
        return ConsumerNames.All
            .Concat(discoveredOnBroker)
            .Distinct(StringComparer.Ordinal)
            .Where(c => !keep.Contains(c))
            .Order(StringComparer.Ordinal)
            .ToList();
    }
}
