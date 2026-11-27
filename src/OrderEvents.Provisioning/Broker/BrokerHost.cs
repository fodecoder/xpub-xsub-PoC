using System.Diagnostics;
using System.Security.Principal;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Win32;

namespace OrderEvents.Provisioning.Broker;

internal sealed record ProcessResult(int ExitCode, string StandardOutput, string StandardError);

internal interface IProcessRunner
{
    Task<ProcessResult> RunAsync(string fileName, string arguments, IReadOnlyDictionary<string, string> environment, TimeSpan timeout, CancellationToken ct);
}

internal sealed class ProcessRunner : IProcessRunner
{
    public async Task<ProcessResult> RunAsync(string fileName, string arguments, IReadOnlyDictionary<string, string> environment, TimeSpan timeout, CancellationToken ct)
    {
        var info = new ProcessStartInfo(fileName, arguments)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
            StandardOutputEncoding = Encoding.UTF8,
            StandardErrorEncoding = Encoding.UTF8,
        };
        foreach (var (key, value) in environment)
        {
            info.Environment[key] = value;
        }

        using var process = Process.Start(info) ?? throw new InvalidOperationException("Process.Start returned null for " + fileName);
        var stdout = process.StandardOutput.ReadToEndAsync(ct);
        var stderr = process.StandardError.ReadToEndAsync(ct);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(timeout);
        try
        {
            await process.WaitForExitAsync(limit.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            process.Kill(entireProcessTree: true);
            throw new ProvisioningException(
                ExitCodes.Unexpected,
                $"'{Path.GetFileName(fileName)} {arguments}' did not finish within {timeout.TotalSeconds:0} s.",
                "The command hangs (often: the RabbitMQ node is not running or the Erlang cookie does not match).",
                "Check the RabbitMQ service and log, then retry.");
        }

        return new ProcessResult(process.ExitCode, await stdout.ConfigureAwait(false), await stderr.ConfigureAwait(false));
    }
}

/// <summary>Where RabbitMQ lives on this machine.</summary>
internal sealed record RabbitMqInstallation(string SbinDirectory, Version? Version, string Base, string BaseSource, string? ErlangHome)
{
    public string RabbitMqCtl => Path.Combine(SbinDirectory, "rabbitmqctl.bat");

    public string RabbitMqPlugins => Path.Combine(SbinDirectory, "rabbitmq-plugins.bat");

    /// <summary>RABBITMQ_CONFIG_FILE defaults to %RABBITMQ_BASE%\rabbitmq(.conf) (docs/relocate, docs/configure).</summary>
    public string ConfigFile =>
        Environment.GetEnvironmentVariable("RABBITMQ_CONFIG_FILE", EnvironmentVariableTarget.Machine) is { Length: > 0 } custom
            ? (Path.HasExtension(custom) ? custom : custom + ".conf")
            : Path.Combine(Base, "rabbitmq.conf");

    public string EnabledPluginsFile => Path.Combine(Base, "enabled_plugins");

    /// <summary>RABBITMQ_MNESIA_BASE defaults to %RABBITMQ_BASE%\db (docs/relocate).</summary>
    public string DataDirectory =>
        Environment.GetEnvironmentVariable("RABBITMQ_MNESIA_BASE", EnvironmentVariableTarget.Machine) is { Length: > 0 } custom
            ? custom
            : Path.Combine(Base, "db");

    /// <summary>Environment for the RabbitMQ .bat tools: same base and Erlang as the service.</summary>
    public IReadOnlyDictionary<string, string> ToolEnvironment()
    {
        var env = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["RABBITMQ_BASE"] = Base };
        if (ErlangHome is not null)
        {
            env["ERLANG_HOME"] = ErlangHome;
        }

        return env;
    }
}

/// <summary>
/// Locates RabbitMQ, its RABBITMQ_BASE and Erlang. Strategy and verification status in docs/adr/0003:
/// explicit options first, then machine environment variables, then the uninstall registry
/// entries and the default "%ProgramFiles%\RabbitMQ Server\rabbitmq_server-X.Y.Z" layout
/// (the registry value names are NOT VERIFIED on a real install in this environment).
/// </summary>
internal static partial class RabbitMqLocator
{
    public static RabbitMqInstallation Locate(string? rabbitMqDir, string? rabbitMqBase, string serviceName)
    {
        var sbin = FindSbin(rabbitMqDir) ?? throw new ProvisioningException(
            ExitCodes.BrokerUnreachable,
            "RabbitMQ is not installed on this machine (rabbitmqctl.bat not found).",
            "RabbitMQ was not installed, or it is installed in a non-standard folder.",
            "Install RabbitMQ with the OrderEvents setup, or pass --rabbitmq-dir \"<folder containing sbin>\".");

        var version = VersionFromFolder(Path.GetDirectoryName(sbin)) ?? VersionFromRegistry();
        var (baseDir, source) = ResolveBase(
            rabbitMqBase,
            Environment.GetEnvironmentVariable("RABBITMQ_BASE", EnvironmentVariableTarget.Machine),
            () => ErlsrvRegistration.Read(serviceName),
            Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData));
        return new RabbitMqInstallation(sbin, version, baseDir, source, FindErlangHome());
    }

    /// <summary>
    /// RABBITMQ_BASE resolution order (lead decision): --rabbitmq-base, machine RABBITMQ_BASE,
    /// the erlsrv registration of the RabbitMQ service (what the service really runs with: APPDATA
    /// is resolved when the service is installed, docs/configure), then %APPDATA%\RabbitMQ of the
    /// current user. Pure, for unit tests; callers log the returned source.
    /// </summary>
    internal static (string Base, string Source) ResolveBase(string? option, string? machineVariable, Func<ErlsrvRegistration?> service, string currentUserAppData)
    {
        if (option is { Length: > 0 })
        {
            return (option, "--rabbitmq-base");
        }

        if (machineVariable is { Length: > 0 })
        {
            return (machineVariable, "machine environment variable RABBITMQ_BASE");
        }

        if (service() is { } registration && registration.RabbitMqBase() is { } fromService)
        {
            return (fromService, "erlsrv registration " + registration.RegistryPath);
        }

        // The bundle runs elevated as the installing administrator, normally the account whose
        // %APPDATA% was embedded when the RabbitMQ service was installed (docs/relocate).
        return (Path.Combine(currentUserAppData, "RabbitMQ"), @"default %APPDATA%\RabbitMQ of the current user");
    }

    public static Version? VersionFromFolder(string? folder)
    {
        var match = folder is null ? Match.Empty : ServerFolderRegex().Match(Path.GetFileName(folder));
        return match.Success && BrokerVersion.TryParse(match.Groups[1].Value, out var v) ? v : null;
    }

    private static string? FindSbin(string? explicitDir)
    {
        if (explicitDir is { Length: > 0 })
        {
            foreach (var candidate in new[] { explicitDir, Path.Combine(explicitDir, "sbin") })
            {
                if (File.Exists(Path.Combine(candidate, "rabbitmqctl.bat")))
                {
                    return candidate;
                }
            }

            return FindServerFolder(explicitDir);
        }

        if (Environment.GetEnvironmentVariable("RABBITMQ_SERVER", EnvironmentVariableTarget.Machine) is { Length: > 0 } server &&
            File.Exists(Path.Combine(server, "sbin", "rabbitmqctl.bat")))
        {
            return Path.Combine(server, "sbin");
        }

        foreach (var root in UninstallLocations().Append(Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ProgramFiles), "RabbitMQ Server")))
        {
            if (FindServerFolder(root) is { } found)
            {
                return found;
            }
        }

        return null;
    }

    /// <summary>Highest rabbitmq_server-X.Y.Z\sbin under <paramref name="root"/>.</summary>
    private static string? FindServerFolder(string root)
    {
        if (!Directory.Exists(root))
        {
            return null;
        }

        return Directory.EnumerateDirectories(root, "rabbitmq_server-*")
            .Select(d => (Dir: d, Version: VersionFromFolder(d)))
            .Where(x => x.Version is not null && File.Exists(Path.Combine(x.Dir, "sbin", "rabbitmqctl.bat")))
            .OrderByDescending(x => x.Version)
            .Select(x => Path.Combine(x.Dir, "sbin"))
            .FirstOrDefault();
    }

    private static IEnumerable<string> UninstallLocations()
    {
        foreach (var entry in RabbitUninstallEntries())
        {
            if (entry.GetValue("InstallLocation") is string location && location.Length > 0)
            {
                yield return location.Trim('"');
            }

            if (entry.GetValue("UninstallString") is string uninstall && uninstall.Length > 0)
            {
                var dir = Path.GetDirectoryName(uninstall.Trim('"'));
                if (dir is not null)
                {
                    yield return dir;
                }
            }
        }
    }

    private static Version? VersionFromRegistry() =>
        RabbitUninstallEntries()
            .Select(e => e.GetValue("DisplayVersion") as string)
            .Select(v => BrokerVersion.TryParse(v, out var parsed) ? parsed : null)
            .FirstOrDefault(v => v is not null);

    private static List<RegistryKey> RabbitUninstallEntries()
    {
        var result = new List<RegistryKey>();
        foreach (var view in new[] { RegistryView.Registry64, RegistryView.Registry32 })
        {
            using var hklm = RegistryKey.OpenBaseKey(RegistryHive.LocalMachine, view);
            using var uninstall = hklm.OpenSubKey(@"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall");
            if (uninstall is null)
            {
                continue;
            }

            foreach (var name in uninstall.GetSubKeyNames())
            {
                var entry = uninstall.OpenSubKey(name);
                if (entry?.GetValue("DisplayName") is string display && display.StartsWith("RabbitMQ", StringComparison.OrdinalIgnoreCase))
                {
                    result.Add(entry);
                }
                else
                {
                    entry?.Dispose();
                }
            }
        }

        return result;
    }

    /// <summary>ERLANG_HOME (machine/process), else HKLM\SOFTWARE\Ericsson\Erlang\&lt;version&gt; default value (NOT VERIFIED), else null.</summary>
    private static string? FindErlangHome()
    {
        foreach (var target in new[] { EnvironmentVariableTarget.Machine, EnvironmentVariableTarget.Process })
        {
            if (Environment.GetEnvironmentVariable("ERLANG_HOME", target) is { Length: > 0 } home && File.Exists(Path.Combine(home, "bin", "erl.exe")))
            {
                return home;
            }
        }

        using var hklm = RegistryKey.OpenBaseKey(RegistryHive.LocalMachine, RegistryView.Registry64);
        using var erlang = hklm.OpenSubKey(@"SOFTWARE\Ericsson\Erlang");
        return erlang?.GetSubKeyNames()
            .Select(n => erlang.OpenSubKey(n)?.GetValue(null) as string)
            .Where(p => p is not null && File.Exists(Path.Combine(p, "bin", "erl.exe")))
            .OrderDescending(StringComparer.OrdinalIgnoreCase)
            .FirstOrDefault();
    }

    [GeneratedRegex(@"^rabbitmq_server-(\d+\.\d+\.\d+.*)$", RegexOptions.IgnoreCase)]
    private static partial Regex ServerFolderRegex();
}

/// <summary>
/// The Windows service registration written by Erlang's erlsrv (RabbitMQ's service wrapper).
/// "Env" entries use the documented "&lt;variable&gt;=&lt;value&gt;" format
/// (https://www.erlang.org/doc/apps/erts/erlsrv_cmd.html, accessed 2026-11-27). The registry
/// location HKLM\SOFTWARE\Ericsson\Erlang\ErlSrv\&lt;version&gt;\&lt;service&gt; and the value names
/// "Env"/"Args" are not documented there (NOT VERIFIED): every version subkey is scanned and
/// anything missing simply falls through to the next resolution step.
/// </summary>
internal sealed partial record ErlsrvRegistration(string RegistryPath, IReadOnlyList<string> Environment, string Arguments)
{
    public static ErlsrvRegistration? Read(string serviceName)
    {
        try
        {
            using var hklm = RegistryKey.OpenBaseKey(RegistryHive.LocalMachine, RegistryView.Registry64);
            using var root = hklm.OpenSubKey(@"SOFTWARE\Ericsson\Erlang\ErlSrv");
            if (root is null)
            {
                return null;
            }

            foreach (var version in root.GetSubKeyNames().OrderDescending(StringComparer.Ordinal))
            {
                using var key = root.OpenSubKey(version + @"\" + serviceName);
                if (key is null)
                {
                    continue;
                }

                IReadOnlyList<string> env = key.GetValue("Env") switch
                {
                    string[] multi => multi,
                    string single => single.Split(['\0', '\n'], StringSplitOptions.RemoveEmptyEntries),
                    _ => [],
                };
                return new ErlsrvRegistration(key.Name, env, key.GetValue("Args") as string ?? string.Empty);
            }
        }
        catch (Exception ex) when (ex is System.Security.SecurityException or UnauthorizedAccessException or IOException)
        {
            // Not readable: resolution continues with the next source.
        }

        return null;
    }

    /// <summary>RABBITMQ_BASE from Env; else derived from enabled_plugins_file or the mnesia dir in Args.</summary>
    public string? RabbitMqBase()
    {
        foreach (var entry in Environment)
        {
            var eq = entry.IndexOf('=', StringComparison.Ordinal);
            if (eq > 0 && entry[..eq].Trim().Equals("RABBITMQ_BASE", StringComparison.OrdinalIgnoreCase) && Normalize(entry[(eq + 1)..]) is { Length: > 0 } value)
            {
                return value;
            }
        }

        var plugins = PluginsFileRegex().Match(Arguments);
        if (plugins.Success)
        {
            return Path.GetDirectoryName(Normalize(plugins.Groups["path"].Value));
        }

        var mnesia = MnesiaDirRegex().Match(Arguments);
        if (mnesia.Success)
        {
            // Layout <base>\db\<node>-mnesia (docs/relocate).
            var db = Path.GetDirectoryName(Normalize(mnesia.Groups["path"].Value));
            return db is not null && Path.GetFileName(db).Equals("db", StringComparison.OrdinalIgnoreCase) ? Path.GetDirectoryName(db) : null;
        }

        return null;
    }

    // Slashes first, so a trailing "/" is trimmed like a trailing "\".
    private static string Normalize(string value) => value.Trim().Replace('/', '\\').Trim('"', '\\').Trim();

    // Paths may be quoted as "..." or \"...\" and use forward slashes (Erlang style).
    [GeneratedRegex(@"enabled_plugins_file\s+\\?""(?<path>[^""]+?)\\?""", RegexOptions.IgnoreCase)]
    private static partial Regex PluginsFileRegex();

    [GeneratedRegex(@"-mnesia\s+dir\s+\\?""(?<path>[^""]+?)\\?""", RegexOptions.IgnoreCase)]
    private static partial Regex MnesiaDirRegex();
}

internal static class Elevation
{
    public static bool IsElevated()
    {
        using var identity = WindowsIdentity.GetCurrent();
        return new WindowsPrincipal(identity).IsInRole(WindowsBuiltInRole.Administrator);
    }

    public static void Require(string command)
    {
        if (!IsElevated())
        {
            throw new ProvisioningException(
                ExitCodes.InsufficientPrivileges,
                $"'{command}' must run with administrator rights.",
                "It changes the RabbitMQ service, its configuration or its data directory.",
                "Open the prompt with 'Run as administrator' (the setup does this automatically) and retry.");
        }
    }
}

/// <summary>Windows service control through sc.exe (numeric STATE codes are locale independent).</summary>
internal sealed partial class WindowsServiceControl(IProcessRunner runner)
{
    public const int Stopped = 1;
    public const int Running = 4;

    private static readonly string Sc = Path.Combine(Environment.SystemDirectory, "sc.exe");

    public async Task<int?> QueryStateAsync(string service, CancellationToken ct)
    {
        var result = await runner.RunAsync(Sc, "query \"" + service + "\"", new Dictionary<string, string>(), TimeSpan.FromSeconds(30), ct).ConfigureAwait(false);
        var match = StateRegex().Match(result.StandardOutput);
        return match.Success ? int.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture) : null;
    }

    public Task StopAsync(string service, TimeSpan timeout, CancellationToken ct) => ChangeAsync(service, "stop", Stopped, timeout, ct);

    public Task StartAsync(string service, TimeSpan timeout, CancellationToken ct) => ChangeAsync(service, "start", Running, timeout, ct);

    private async Task ChangeAsync(string service, string verb, int target, TimeSpan timeout, CancellationToken ct)
    {
        if (await QueryStateAsync(service, ct).ConfigureAwait(false) == target)
        {
            return;
        }

        var result = await runner.RunAsync(Sc, verb + " \"" + service + "\"", new Dictionary<string, string>(), TimeSpan.FromSeconds(60), ct).ConfigureAwait(false);
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (await QueryStateAsync(service, ct).ConfigureAwait(false) == target)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
        }

        throw new ProvisioningException(
            ExitCodes.Unexpected,
            $"Windows service '{service}' did not {verb} within {timeout.TotalSeconds:0} s (sc.exe exit code {result.ExitCode}).",
            "The service is stuck or failed to start (see the RabbitMQ log and the Windows Event Log).",
            $"Check 'sc query \"{service}\"' and the RabbitMQ log, then retry.");
    }

    [GeneratedRegex(@"STATE\s+:\s+(\d+)")]
    private static partial Regex StateRegex();
}
