using System.Globalization;
using System.Text.Json;
using OrderEvents.Contracts;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Preflight;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Broker;

internal sealed record BrokerLocationOptions(string? RabbitMqDir, string? RabbitMqBase, string ServiceName, TimeSpan Timeout);

internal sealed record BrokerConfigureSettings(int AmqpPort, int ManagementPort, string ManagementIp, BrokerLocationOptions Location);

internal sealed record BrokerPreUpgradeSettings(string? BackupDir, int ManagementPort, BrokerLocationOptions Location);

/// <summary>Runs rabbitmqctl/rabbitmq-plugins .bat files with the service's RABBITMQ_BASE and ERLANG_HOME.</summary>
internal sealed class RabbitMqCli(IProcessRunner runner, RabbitMqInstallation installation, ILogger log)
{
    private static readonly string Cmd = Path.Combine(Environment.SystemDirectory, "cmd.exe");

    public async Task<ProcessResult> RunAsync(string bat, string arguments, TimeSpan timeout, CancellationToken ct, bool throwOnError = true)
    {
        log.Information("Running {Tool} {Arguments}", Path.GetFileName(bat), arguments);
        var result = await runner.RunAsync(Cmd, "/d /s /c \"\"" + bat + "\" " + arguments + "\"", installation.ToolEnvironment(), timeout, ct).ConfigureAwait(false);
        if (result.ExitCode != 0 && throwOnError)
        {
            throw new ProvisioningException(
                ExitCodes.BrokerApiError,
                $"'{Path.GetFileName(bat)} {arguments}' failed with exit code {result.ExitCode}: {Trim(result.StandardError + result.StandardOutput)}",
                "The RabbitMQ node is not running, or the Erlang cookie of this account differs from the service's (rabbitmqctl cannot authenticate to the node).",
                "Check that the RabbitMQ service is running; copy %SystemRoot%\\System32\\config\\systemprofile\\.erlang.cookie to %USERPROFILE% if needed (see https://www.rabbitmq.com/docs/install-windows).");
        }

        return result;
    }

    private static string Trim(string s)
    {
        s = s.Trim();
        return s.Length <= 600 ? s : s[..600] + "...";
    }
}

/// <summary>Writes rabbitmq.conf, enables the management plugin, restarts if needed, enables feature flags.</summary>
internal sealed class BrokerConfigureCommand(IProcessRunner runner, TextWriter output, ILogger log)
{
    public async Task<int> RunAsync(BrokerConfigureSettings s, CancellationToken ct)
    {
        PreflightCommand.ValidatePorts(("--amqp-port", s.AmqpPort), ("--management-port", s.ManagementPort));
        if (!System.Net.IPAddress.TryParse(s.ManagementIp, out _))
        {
            throw ProvisioningException.InvalidArguments($"--management-ip '{s.ManagementIp}' is not an IP address.", "Use 127.0.0.1 (default, dashboard local only) or 0.0.0.0.");
        }

        Elevation.Require("broker-configure");
        var install = LocateAndLog(s.Location, log);

        var confChanged = WriteConf(install, s);

        var pluginsBefore = ReadOrNull(install.EnabledPluginsFile);
        var cli = new RabbitMqCli(runner, install, log);
        await cli.RunAsync(install.RabbitMqPlugins, "enable --offline rabbitmq_management", s.Location.Timeout, ct).ConfigureAwait(false);
        var pluginsChanged = !string.Equals(pluginsBefore, ReadOrNull(install.EnabledPluginsFile), StringComparison.Ordinal);

        var services = new WindowsServiceControl(runner);
        if (await services.QueryStateAsync(s.Location.ServiceName, ct).ConfigureAwait(false) is null)
        {
            throw new ProvisioningException(
                ExitCodes.BrokerUnreachable,
                $"Windows service '{s.Location.ServiceName}' does not exist.",
                "The RabbitMQ installer did not register the service, or it uses a different name.",
                "Re-run the RabbitMQ installer, or pass --service-name.");
        }

        if (confChanged || pluginsChanged)
        {
            log.Information("Restarting service {ServiceName} to apply the configuration (config changed {ConfChanged}, plugins changed {PluginsChanged})", s.Location.ServiceName, confChanged, pluginsChanged);
            await services.StopAsync(s.Location.ServiceName, s.Location.Timeout, ct).ConfigureAwait(false);
        }
        else
        {
            log.Information("Configuration unchanged: no restart needed; ensuring the service is running");
        }

        // Always start: the bundle installs RabbitMQ with /NOSERVICERUN, so on a fresh install the
        // service is stopped even when nothing changed here (no-op when it is already running).
        log.Information("Service {ServiceName} state before start: {State}", s.Location.ServiceName, await services.QueryStateAsync(s.Location.ServiceName, ct).ConfigureAwait(false));
        await services.StartAsync(s.Location.ServiceName, s.Location.Timeout, ct).ConfigureAwait(false);
        var probeIp = s.ManagementIp is "0.0.0.0" or "::" ? "127.0.0.1" : s.ManagementIp;
        await WaitForManagementAsync(probeIp, s.ManagementPort, s.Location.Timeout, log, ct).ConfigureAwait(false);

        // Pre-requisite for every future upgrade (https://www.rabbitmq.com/docs/upgrade).
        await cli.RunAsync(install.RabbitMqCtl, "enable_feature_flag all", s.Location.Timeout, ct).ConfigureAwait(false);

        output.WriteLine($"rabbitmq.conf: {install.ConfigFile} ({(confChanged ? "updated" : "unchanged")})");
        output.WriteLine($"AMQP port {s.AmqpPort}, management http://{probeIp}:{s.ManagementPort}/ (bound to {s.ManagementIp})");
        log.Information("broker-configure complete");
        return ExitCodes.Ok;
    }

    internal static RabbitMqInstallation LocateAndLog(BrokerLocationOptions location, ILogger log)
    {
        var install = RabbitMqLocator.Locate(location.RabbitMqDir, location.RabbitMqBase, location.ServiceName);
        log.Information(
            "RabbitMQ {Version} found in {Sbin}; RABBITMQ_BASE {Base} (source: {BaseSource}); ERLANG_HOME {ErlangHome}",
            install.Version?.ToString() ?? "unknown", install.SbinDirectory, install.Base, install.BaseSource, install.ErlangHome ?? "(resolved by rabbitmq-env.bat)");
        return install;
    }

    public static async Task WaitForManagementAsync(string ip, int port, TimeSpan timeout, ILogger log, CancellationToken ct)
    {
        using var factory = new HttpManagementClientFactory(ip, port, TimeSpan.FromSeconds(5));
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (await factory.ProbeAsync(ct).ConfigureAwait(false))
            {
                log.Information("Management API answers on {Endpoint}", factory.BaseAddress);
                return;
            }

            await Task.Delay(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
        }

        throw new ProvisioningException(
            ExitCodes.BrokerUnreachable,
            $"The management API did not answer on {factory.BaseAddress} within {timeout.TotalSeconds:0} s.",
            "RabbitMQ failed to start (wrong Erlang, port taken, invalid rabbitmq.conf) or starts slowly.",
            "Read the newest file in RABBITMQ_BASE\\log, fix the cause, and run broker-configure again.");
    }

    private bool WriteConf(RabbitMqInstallation install, BrokerConfigureSettings s)
    {
        var path = install.ConfigFile;
        var existing = ReadOrNull(path);
        var merge = RabbitConf.Merge(existing, RabbitConf.ManagedKeys(s.AmqpPort, s.ManagementPort, s.ManagementIp));
        foreach (var warning in merge.Warnings)
        {
            log.Warning("rabbitmq.conf: {Warning}", warning);
        }

        if (!merge.Changed)
        {
            log.Information("Unchanged: {ConfigFile}", path);
            return false;
        }

        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        if (existing is not null)
        {
            var backup = path + "." + DateTime.Now.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture) + ".bak";
            File.Copy(path, backup, overwrite: false);
            log.Information("Saved previous configuration to {Backup}", backup);
        }

        var temp = path + ".tmp";
        File.WriteAllText(temp, merge.Content);
        File.Move(temp, path, overwrite: true);
        log.Information("Changed: {ConfigFile}", path);
        return true;
    }

    internal static string? ReadOrNull(string path) => File.Exists(path) ? File.ReadAllText(path) : null;
}

/// <summary>
/// Before the bundle upgrades RabbitMQ: version window check, all stable feature flags enabled,
/// service stopped, data directory copied. Never deletes anything.
/// </summary>
internal sealed class BrokerPreUpgradeCommand(IProcessRunner runner, TextWriter output, ILogger log)
{
    public async Task<int> RunAsync(BrokerPreUpgradeSettings s, CancellationToken ct)
    {
        Elevation.Require("broker-pre-upgrade");
        MachineFolders.VerifyRootOwnership(log);
        var install = BrokerConfigureCommand.LocateAndLog(s.Location, log);
        var installed = install.Version ?? throw new ProvisioningException(
            ExitCodes.UpgradeNotSupported,
            "Cannot determine the installed RabbitMQ version.",
            $"The install folder '{install.SbinDirectory}' does not follow rabbitmq_server-X.Y.Z and no uninstall entry reports a version.",
            "Check the version in the dashboard (bottom of the page) and contact support; do not continue the upgrade.");

        var decision = UpgradePolicy.Evaluate(installed, ToolMetadata.BundledRabbitMqVersion, ToolMetadata.MinUpgradableRabbitMqVersion);
        log.Information("Installed RabbitMQ {Installed}, bundled {Bundled}, minimum upgradable {Minimum}: {Decision}", installed, ToolMetadata.BundledRabbitMqVersion, ToolMetadata.MinUpgradableRabbitMqVersion, decision);
        switch (decision)
        {
            case UpgradeDecision.AlreadyCurrent:
                output.WriteLine($"RabbitMQ {installed} is already the bundled version: nothing to do.");
                return ExitCodes.Ok;
            case UpgradeDecision.TooOld:
                throw new ProvisioningException(
                    ExitCodes.UpgradeNotSupported,
                    $"RabbitMQ {installed} cannot be upgraded directly to {ToolMetadata.BundledRabbitMqVersion}.",
                    $"The upgrade guide supports in-place upgrades only from {ToolMetadata.MinUpgradableRabbitMqVersion} or later.",
                    $"Upgrade RabbitMQ to {ToolMetadata.MinUpgradableRabbitMqVersion}.x first (https://www.rabbitmq.com/docs/upgrade), then run the setup again.");
            case UpgradeDecision.Downgrade:
                throw new ProvisioningException(
                    ExitCodes.UpgradeNotSupported,
                    $"Installed RabbitMQ {installed} is newer than the bundled {ToolMetadata.BundledRabbitMqVersion}.",
                    "Downgrades are not supported by RabbitMQ.",
                    "Keep the installed broker: run the setup without the broker upgrade, or use a newer OrderEvents setup.");
        }

        var services = new WindowsServiceControl(runner);
        var cli = new RabbitMqCli(runner, install, log);
        if (await services.QueryStateAsync(s.Location.ServiceName, ct).ConfigureAwait(false) != WindowsServiceControl.Running)
        {
            log.Information("Starting {ServiceName} to enable feature flags before the upgrade", s.Location.ServiceName);
            await services.StartAsync(s.Location.ServiceName, s.Location.Timeout, ct).ConfigureAwait(false);
        }

        await cli.RunAsync(install.RabbitMqCtl, "await_startup", s.Location.Timeout, ct).ConfigureAwait(false);
        await cli.RunAsync(install.RabbitMqCtl, "enable_feature_flag all", s.Location.Timeout, ct).ConfigureAwait(false);
        var flags = await cli.RunAsync(install.RabbitMqCtl, "list_feature_flags name state stability --formatter json --silent", s.Location.Timeout, ct).ConfigureAwait(false);
        var disabled = UpgradePolicy.DisabledStableFlags(flags.StandardOutput);
        if (disabled.Count > 0)
        {
            throw new ProvisioningException(
                ExitCodes.UpgradeNotSupported,
                $"Stable feature flags still disabled: {string.Join(", ", disabled)}.",
                "The upgrade guide requires all stable feature flags to be enabled before upgrading; otherwise the new version may refuse to start.",
                "Run 'rabbitmqctl enable_feature_flag all' as administrator, check the RabbitMQ log for the reason, then retry.");
        }

        log.Information("All stable feature flags are enabled");

        var source = install.DataDirectory;
        var backupRoot = s.BackupDir ?? Path.Combine(Deployment.Root, "broker-backup");
        var target = Path.Combine(backupRoot, DateTime.Now.ToString("yyyyMMdd-HHmmss", CultureInfo.InvariantCulture) + "-rabbitmq-" + installed);

        // The copy contains password hashes and queued payloads: SYSTEM + Administrators only,
        // never the inherited %ProgramData% ACL (Users: read).
        MachineFolders.EnsureAdminOnlyDirectory(backupRoot, log);
        MachineFolders.EnsureAdminOnlyDirectory(target, log);
        EnsureSpace(source, target);

        log.Information("Stopping {ServiceName} for a consistent copy of {DataDirectory}", s.Location.ServiceName, source);
        await services.StopAsync(s.Location.ServiceName, s.Location.Timeout, ct).ConfigureAwait(false);

        var copied = CopyDirectory(source, Path.Combine(target, "db"));
        foreach (var file in new[] { install.ConfigFile, Path.Combine(install.Base, "advanced.config"), install.EnabledPluginsFile, Path.Combine(install.Base, "rabbitmq-env-conf.bat") })
        {
            if (File.Exists(file))
            {
                File.Copy(file, Path.Combine(target, Path.GetFileName(file)));
                copied++;
            }
        }

        File.WriteAllText(Path.Combine(target, "backup-info.txt"), string.Join(Environment.NewLine,
            "Created by OrderEvents.Provisioning broker-pre-upgrade " + ToolMetadata.ProductVersion,
            "UTC: " + DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture),
            "RabbitMQ version: " + installed,
            "Upgrade target: " + ToolMetadata.BundledRabbitMqVersion,
            "Data directory: " + source,
            "RABBITMQ_BASE: " + install.Base,
            "Restore: stop the service, replace the data directory with the 'db' folder, reinstall the previous RabbitMQ version, start the service."));

        log.Information("Backup of {Files} files written to {BackupDirectory}; service {ServiceName} left stopped for the upgrade", copied, target, s.Location.ServiceName);
        output.WriteLine($"Backup: {target}");
        return ExitCodes.Ok;
    }

    private static void EnsureSpace(string source, string target)
    {
        if (!Directory.Exists(source))
        {
            throw new ProvisioningException(
                ExitCodes.UpgradeNotSupported,
                $"RabbitMQ data directory '{source}' not found.",
                "RABBITMQ_BASE is not the default %APPDATA%\\RabbitMQ of this account (e.g. RabbitMQ was installed by another administrator).",
                "Pass --rabbitmq-base with the folder that contains 'db' (shown in the dashboard: Overview > Nodes > Paths). Do not upgrade without a backup.");
        }

        var needed = new DirectoryInfo(source).EnumerateFiles("*", SearchOption.AllDirectories).Sum(f => f.Length);
        Directory.CreateDirectory(target);
        var free = new DriveInfo(Path.GetPathRoot(Path.GetFullPath(target))!).AvailableFreeSpace;
        if (free < needed * 2)
        {
            throw new ProvisioningException(
                ExitCodes.Unexpected,
                $"Not enough disk space for the broker backup: {needed / 1048576} MB needed (x2 margin), {free / 1048576} MB free on the target drive.",
                "The data directory is large (many queued messages) or the disk is nearly full.",
                "Free disk space or pass --backup-dir on another drive, then retry.");
        }
    }

    private static int CopyDirectory(string source, string target)
    {
        var count = 0;
        foreach (var dir in Directory.EnumerateDirectories(source, "*", SearchOption.AllDirectories))
        {
            Directory.CreateDirectory(Path.Combine(target, Path.GetRelativePath(source, dir)));
        }

        Directory.CreateDirectory(target);
        foreach (var file in Directory.EnumerateFiles(source, "*", SearchOption.AllDirectories))
        {
            File.Copy(file, Path.Combine(target, Path.GetRelativePath(source, file)), overwrite: false);
            count++;
        }

        return count;
    }
}

internal enum UpgradeDecision
{
    Upgrade,
    AlreadyCurrent,
    TooOld,
    Downgrade,
}

internal static class UpgradePolicy
{
    public static UpgradeDecision Evaluate(Version installed, Version bundled, Version minimum) =>
        installed == bundled ? UpgradeDecision.AlreadyCurrent
        : installed > bundled ? UpgradeDecision.Downgrade
        : installed < minimum ? UpgradeDecision.TooOld
        : UpgradeDecision.Upgrade;

    /// <summary>Parses `rabbitmqctl list_feature_flags name state stability --formatter json`.</summary>
    public static IReadOnlyList<string> DisabledStableFlags(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.EnumerateArray()
            .Where(f => Get(f, "state") != "enabled" && Get(f, "stability") is "stable" or "required")
            .Select(f => Get(f, "name"))
            .ToList();
    }

    private static string Get(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) ? (v.ValueKind == JsonValueKind.String ? v.GetString() ?? string.Empty : v.GetRawText()) : string.Empty;
}
