using System.Reflection;

namespace OrderEvents.Provisioning;

/// <summary>
/// Versions baked in at build time from Versions.props (AssemblyMetadata items in the csproj),
/// so the tool and the bundle can never disagree on the bundled RabbitMQ version.
/// </summary>
internal static class ToolMetadata
{
    private static readonly Dictionary<string, string?> Values =
        typeof(ToolMetadata).Assembly
            .GetCustomAttributes<AssemblyMetadataAttribute>()
            .GroupBy(a => a.Key, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.Last().Value, StringComparer.Ordinal);

    public static Version BundledRabbitMqVersion => Get("RabbitMqVersion");

    public static Version MinUpgradableRabbitMqVersion => Get("RabbitMqMinUpgradableFrom");

    public static string ProductVersion =>
        Values.TryGetValue("OrderEventsVersion", out var v) && !string.IsNullOrEmpty(v) ? v : "unknown";

    private static Version Get(string key) =>
        Values.TryGetValue(key, out var raw) && BrokerVersion.TryParse(raw, out var version)
            ? version
            : throw new InvalidOperationException($"Assembly metadata '{key}' is missing or invalid; the build did not import Versions.props.");
}

/// <summary>Parses RabbitMQ version strings such as "4.2.3", "4.4.1+1.g1234" or "4.4.0-beta.2".</summary>
internal static class BrokerVersion
{
    public static bool TryParse(string? raw, out Version version)
    {
        version = new Version(0, 0);
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        var core = raw.Trim();
        var cut = core.IndexOfAny(['-', '+', ' ']);
        if (cut >= 0)
        {
            core = core[..cut];
        }

        if (!Version.TryParse(core, out var parsed))
        {
            return false;
        }

        // Normalise "4.4" to "4.4.0" so comparisons with three-part versions behave.
        version = new Version(parsed.Major, parsed.Minor, Math.Max(parsed.Build, 0));
        return true;
    }
}
