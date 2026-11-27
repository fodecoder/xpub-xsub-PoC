namespace OrderEvents.Provisioning.Broker;

internal sealed record ConfMergeResult(string Content, bool Changed, IReadOnlyList<string> Warnings);

/// <summary>
/// Merges keys into a rabbitmq.conf (new-style "sysctl" format: one "key = value" per line,
/// '#' comments; https://www.rabbitmq.com/docs/configure, accessed 2026-11-26).
/// Lines owned by support (other keys, comments) are preserved verbatim; only the managed keys
/// are replaced in place or appended in a marked block.
/// </summary>
internal static class RabbitConf
{
    public const string ManagedMarker = "# Managed by OrderEvents.Provisioning (broker-configure). Other lines are preserved.";

    public static IReadOnlyDictionary<string, string> ManagedKeys(int amqpPort, int managementPort, string managementIp) =>
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["listeners.tcp.default"] = amqpPort.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["management.tcp.port"] = managementPort.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["management.tcp.ip"] = managementIp,
        };

    public static ConfMergeResult Merge(string? existing, IReadOnlyDictionary<string, string> keys)
    {
        var newline = existing?.Contains("\r\n", StringComparison.Ordinal) != false ? "\r\n" : "\n";
        var lines = (existing ?? string.Empty).Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n').ToList();
        if (lines.Count > 0 && lines[^1].Length == 0)
        {
            lines.RemoveAt(lines.Count - 1);
        }

        var warnings = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var changed = false;

        for (var i = 0; i < lines.Count; i++)
        {
            if (!TryParse(lines[i], out var key, out var value))
            {
                continue;
            }

            if (keys.TryGetValue(key, out var desired))
            {
                seen.Add(key);
                if (value != desired)
                {
                    lines[i] = key + " = " + desired;
                    changed = true;
                }
            }
            else if (key.StartsWith("listeners.tcp.", StringComparison.Ordinal))
            {
                warnings.Add($"Additional AMQP listener '{key} = {value}' is kept: the broker will also listen there.");
            }
        }

        var missing = keys.Where(k => !seen.Contains(k.Key)).ToList();
        if (missing.Count > 0)
        {
            if (!lines.Contains(ManagedMarker, StringComparer.Ordinal))
            {
                if (lines.Count > 0 && lines[^1].Length > 0)
                {
                    lines.Add(string.Empty);
                }

                lines.Add(ManagedMarker);
            }

            lines.AddRange(missing.Select(k => k.Key + " = " + k.Value));
            changed = true;
        }

        return new ConfMergeResult(string.Join(newline, lines) + newline, changed, warnings);
    }

    private static bool TryParse(string line, out string key, out string value)
    {
        key = value = string.Empty;
        var trimmed = line.Trim();
        if (trimmed.Length == 0 || trimmed[0] == '#')
        {
            return false;
        }

        var eq = trimmed.IndexOf('=', StringComparison.Ordinal);
        if (eq <= 0)
        {
            return false;
        }

        key = trimmed[..eq].Trim();
        value = trimmed[(eq + 1)..].Trim();
        return true;
    }
}
