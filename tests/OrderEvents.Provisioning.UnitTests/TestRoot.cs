using System.Runtime.CompilerServices;
using OrderEvents.Contracts;

namespace OrderEvents.Provisioning.UnitTests;

/// <summary>
/// Every test runs against a throw-away ORDEREVENTS_ROOT: without it, CLI tests created
/// %ProgramData%\OrderEvents\logs as the (non-admin) test user, which is exactly the
/// "squatted" folder that the ownership check must reject on a real machine.
/// </summary>
internal static class TestRoot
{
    public static string Path { get; } = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "oe-prov-tests-" + Environment.ProcessId);

    [ModuleInitializer]
    internal static void Initialize() => Environment.SetEnvironmentVariable(Deployment.RootEnvironmentVariable, Path);
}
