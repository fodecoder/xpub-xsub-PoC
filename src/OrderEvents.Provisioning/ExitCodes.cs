using System.Runtime.Versioning;

[assembly: SupportedOSPlatform("windows")]

namespace OrderEvents.Provisioning;

/// <summary>
/// Process exit codes. Contract with the bundle, the MSI custom actions and the support
/// runbook (docs/PLAN.md §3.4): never renumber, only add.
/// </summary>
internal static class ExitCodes
{
    public const int Ok = 0;
    public const int Unexpected = 1;
    public const int InvalidArguments = 2;
    public const int PortInvalidOrInUse = 3;
    public const int BrokerUnreachable = 4;
    public const int AuthenticationFailed = 5;
    public const int UpgradeNotSupported = 6;
    public const int BrokerApiError = 7;
    public const int InsufficientPrivileges = 8;
}

/// <summary>
/// A failure the tool understands. The three parts are printed separately so that support
/// staff always get: what failed, the likely cause, what to do next.
/// </summary>
internal sealed class ProvisioningException : Exception
{
    public ProvisioningException(int exitCode, string what, string cause, string action, Exception? inner = null)
        : base(what, inner)
    {
        ExitCode = exitCode;
        What = what;
        Cause = cause;
        Action = action;
    }

    public ProvisioningException()
        : this(ExitCodes.Unexpected, "Unexpected error.", "Unknown.", "See the log file.")
    {
    }

    public ProvisioningException(string message)
        : this(ExitCodes.Unexpected, message, "Unknown.", "See the log file.")
    {
    }

    public ProvisioningException(string message, Exception innerException)
        : this(ExitCodes.Unexpected, message, "Unknown.", "See the log file.", innerException)
    {
    }

    public int ExitCode { get; }

    public string What { get; }

    public string Cause { get; }

    public string Action { get; }

    public static ProvisioningException InvalidArguments(string what, string action) =>
        new(ExitCodes.InvalidArguments, what, "The command line or an ORDEREVENTS_* environment variable has an invalid value.", action);
}
