namespace OrderEvents.Contracts;

/// <summary>
/// Machine layout shared by installer, provisioning and services.
/// Root defaults to %ProgramData%\OrderEvents; ORDEREVENTS_ROOT overrides it
/// (used by tests and the console demo, which run without admin rights).
/// </summary>
public static class Deployment
{
    public const string RootEnvironmentVariable = "ORDEREVENTS_ROOT";

    /// <summary>Written by the installer (MSI IniFile table); rewritten on every install/upgrade.</summary>
    public const string InstallerConfigFile = "installer.ini";

    /// <summary>Edited by support; never touched by the installer; loaded last so it wins.</summary>
    public const string OverrideConfigFile = "override.json";

    public static string Root =>
        Environment.GetEnvironmentVariable(RootEnvironmentVariable) is { Length: > 0 } custom
            ? custom
            : Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData), "OrderEvents");

    public static string ConfigDirectory => Path.Combine(Root, "config");

    public static string SecretsDirectory => Path.Combine(Root, "secrets");

    public static string LogDirectory(string serviceName) => Path.Combine(Root, "logs", serviceName);

    public static string DataDirectory(string serviceName) => Path.Combine(Root, "data", serviceName);

    /// <summary>Encrypted credential file of a broker user (see docs/adr/0004).</summary>
    public static string CredentialFile(string brokerUser) => Path.Combine(SecretsDirectory, brokerUser + ".cred");
}

/// <summary>Windows service names (also log folder names and Event Log sources).</summary>
public static class ServiceNames
{
    public const string PublisherApi = "OrderEvents.PublisherApi";
    public const string Billing = "OrderEvents.Billing";
    public const string Shipping = "OrderEvents.Shipping";
    public const string Audit = "OrderEvents.Audit";
    public const string Provisioning = "OrderEvents.Provisioning";

    public static string ForConsumer(string consumer) => consumer switch
    {
        ConsumerNames.Billing => Billing,
        ConsumerNames.Shipping => Shipping,
        ConsumerNames.Audit => Audit,
        _ => "OrderEvents." + char.ToUpperInvariant(consumer[0]) + consumer[1..],
    };
}
