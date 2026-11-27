using System.CommandLine;
using System.CommandLine.Help;
using System.Globalization;
using OrderEvents.Contracts;
using OrderEvents.Provisioning.Broker;
using OrderEvents.Provisioning.Diagnostics;
using OrderEvents.Provisioning.Logging;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Preflight;
using OrderEvents.Provisioning.Provision;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Cli;

/// <summary>
/// Command line contract (docs/PLAN.md §3.4). Every value option can also come from an
/// ORDEREVENTS_* environment variable (the installer passes values that way); the command line wins.
/// </summary>
internal static class CommandLine
{
    public const int DefaultAmqpPort = 5672;
    public const int DefaultManagementPort = 15672;
    public const int DefaultHttpPort = 5080;

    public static async Task<int> RunAsync(
        string[] args, Func<string, string?> environment, TextWriter output, TextWriter error, Func<IReadOnlyDictionary<string, string>>? installerConfig = null)
    {
        var root = Build(environment, output, installerConfig);
        var parse = root.Parse(args);
        if (parse.Errors.Count > 0 && parse.Action is not HelpAction)
        {
            foreach (var e in parse.Errors)
            {
                await error.WriteLineAsync("ERROR: " + e.Message).ConfigureAwait(false);
            }

            await error.WriteLineAsync("Run 'OrderEvents.Provisioning <command> --help' for usage.").ConfigureAwait(false);
            return ExitCodes.InvalidArguments;
        }

        return await parse.InvokeAsync(new InvocationConfiguration { EnableDefaultExceptionHandler = false, Output = output, Error = error }).ConfigureAwait(false);
    }

    public static RootCommand Build(Func<string, string?> environment, TextWriter output, Func<IReadOnlyDictionary<string, string>>? installerConfig = null)
    {
        var ini = new Lazy<IReadOnlyDictionary<string, string>>(installerConfig ?? (() => InstallerIni.Load(InstallerIni.DefaultPath)));
        installerConfig = () => ini.Value;
        var verbose = new Option<bool>("--verbose") { Description = "Debug-level logging.", Recursive = true };
        var host = StringOption("--host", "ORDEREVENTS_HOST", "Broker host name for the management API.", "localhost");
        var amqpPort = PortOption("--amqp-port", "ORDEREVENTS_AMQP_PORT", "AMQP port of RabbitMQ.", DefaultAmqpPort);
        var managementPort = PortOption("--management-port", "ORDEREVENTS_MANAGEMENT_PORT", "Management (HTTP API/dashboard) port.", DefaultManagementPort);
        var httpPort = PortOption("--http-port", "ORDEREVENTS_HTTP_PORT", "HTTP port of OrderEvents.PublisherApi.", DefaultHttpPort);
        var adminUser = StringOption("--admin-user", "ORDEREVENTS_ADMIN_USER", "Administrator used to bootstrap orderevents-admin when its .cred file is missing and guest is unavailable.", null);
        var adminPasswordEnv = StringOption("--admin-password-env", "ORDEREVENTS_ADMIN_PASSWORD_ENV", "NAME of the environment variable holding the --admin-user password (never pass passwords on the command line).", null);
        var rabbitDir = StringOption("--rabbitmq-dir", "ORDEREVENTS_RABBITMQ_DIR", "RabbitMQ install folder (contains sbin). Default: detected.", null);
        var rabbitBase = StringOption("--rabbitmq-base", "ORDEREVENTS_RABBITMQ_BASE", "RABBITMQ_BASE of the service. Default, in order: machine variable RABBITMQ_BASE, the erlsrv registration of the RabbitMQ service (HKLM\\SOFTWARE\\Ericsson\\Erlang\\ErlSrv), %APPDATA%\\RabbitMQ of the current user.", null);
        var serviceName = StringOption("--service-name", "ORDEREVENTS_RABBITMQ_SERVICE", "Windows service name of RabbitMQ.", "RabbitMQ");
        var timeout = new Option<int?>("--timeout-seconds") { Description = "Timeout for service start/stop and tools. Env: ORDEREVENTS_TIMEOUT_SECONDS. Default: 180." };

        var root = new RootCommand("OrderEvents broker provisioning tool (" + ToolMetadata.ProductVersion + "). Exit codes: 0 ok, 1 unexpected, 2 invalid arguments, 3 port invalid/in use, 4 broker unreachable/not installed, 5 authentication failed, 6 upgrade not supported, 7 broker API error/degraded, 8 administrator rights required.");
        root.Options.Add(verbose);

        // preflight
        var brokerExpected = StringOption("--broker-expected", "ORDEREVENTS_BROKER_EXPECTED", "installed | absent. Omit to accept both.", null);
        var preflight = new Command("preflight", "Validates ports (range, distinct, in use by whom) and the owner of %ProgramData%\\OrderEvents. Changes nothing.") { amqpPort, managementPort, httpPort, brokerExpected };
        preflight.SetAction((p, ct) => Execute(p, verbose, log =>
        {
            MachineFolders.VerifyRootOwnership(log);
            var o = new Reader(p, environment, installerConfig, log);
            var settings = new PreflightSettings(
                o.Port(amqpPort, "ORDEREVENTS_AMQP_PORT", DefaultAmqpPort),
                o.Port(managementPort, "ORDEREVENTS_MANAGEMENT_PORT", DefaultManagementPort),
                o.Port(httpPort, "ORDEREVENTS_HTTP_PORT", DefaultHttpPort),
                PreflightCommand.ParseExpectation(o.String(brokerExpected, "ORDEREVENTS_BROKER_EXPECTED", null)));
            return new PreflightCommand(new SystemPortProbe(), log).RunAsync(settings, ct);
        }, ct));
        root.Subcommands.Add(preflight);

        // provision
        var consumers = StringOption("--consumers", "ORDEREVENTS_CONSUMERS", "REQUIRED. Comma separated consumers to provision, e.g. billing,shipping,audit (\"\" = none).", null);
        var removeUnselected = new Option<bool>("--remove-unselected") { Description = "Remove queue, DLQ, user and .cred of known consumers not in --consumers (empty queues only, unless --force)." };
        var force = new Option<bool>("--force") { Description = "With --remove-unselected: also delete queues that still hold messages (MESSAGES ARE LOST)." };
        var accounts = StringOption("--accounts", "ORDEREVENTS_ACCOUNTS", "Who may read the .cred files: service (NT SERVICE\\<service>), current-user (console demo) or none (SYSTEM/Administrators only).", "service");
        var disableGuest = new Option<bool>("--disable-guest") { Description = "Delete the default guest user (only when the setup installed the broker itself)." };
        var provision = new Command("provision", "Idempotently creates vhost, exchanges, quorum queues, DLQs, bindings, users, permissions and .cred files.")
        {
            host, amqpPort, managementPort, consumers, removeUnselected, force, accounts, disableGuest, adminUser, adminPasswordEnv,
        };
        provision.SetAction((p, ct) => Execute(p, verbose, async log =>
        {
            MachineFolders.VerifyRootOwnership(log);
            var o = new Reader(p, environment, installerConfig, log);
            var consumerText = o.String(consumers, "ORDEREVENTS_CONSUMERS", null) ?? throw ProvisioningException.InvalidArguments(
                "--consumers is required.", "Pass the selected consumers, e.g. --consumers billing,shipping,audit, or --consumers \"\" for none.");
            var mgmt = o.Port(managementPort, "ORDEREVENTS_MANAGEMENT_PORT", DefaultManagementPort);
            var amqp = o.Port(amqpPort, "ORDEREVENTS_AMQP_PORT", DefaultAmqpPort);
            PreflightCommand.ValidatePorts(("--amqp-port", amqp), ("--management-port", mgmt));
            var settings = new ProvisionSettings(
                o.String(host, "ORDEREVENTS_HOST", "localhost")!,
                amqp,
                mgmt,
                ConsumerList.Parse(consumerText),
                p.GetValue(removeUnselected),
                p.GetValue(force),
                CredentialReaders.Parse(o.String(accounts, "ORDEREVENTS_ACCOUNTS", "service")),
                p.GetValue(disableGuest),
                Admin(o));
            using var factory = new HttpManagementClientFactory(settings.Host, settings.ManagementPort, TimeSpan.FromSeconds(30));
            return await new ProvisionCommand(factory, new CredentialStoreSecretStore(), new RandomPasswordGenerator(), environment, s => new AmqpChecks(s.Host, s.AmqpPort, Topology.VirtualHost), output, log)
                .RunAsync(settings, ct).ConfigureAwait(false);
        }, ct));
        root.Subcommands.Add(provision);

        // broker-configure
        var managementIp = StringOption("--management-ip", "ORDEREVENTS_MANAGEMENT_IP", "Interface of the dashboard/API (management.tcp.ip). 0.0.0.0 exposes it on the network.", "127.0.0.1");
        var configure = new Command("broker-configure", "Administrator: merges rabbitmq.conf (ports, dashboard on 127.0.0.1), enables rabbitmq_management, restarts RabbitMQ if needed, enables all stable feature flags.")
        {
            amqpPort, managementPort, managementIp, rabbitDir, rabbitBase, serviceName, timeout,
        };
        configure.SetAction((p, ct) => Execute(p, verbose, log =>
        {
            var o = new Reader(p, environment, installerConfig, log);
            var settings = new BrokerConfigureSettings(
                o.Port(amqpPort, "ORDEREVENTS_AMQP_PORT", DefaultAmqpPort),
                o.Port(managementPort, "ORDEREVENTS_MANAGEMENT_PORT", DefaultManagementPort),
                o.String(managementIp, "ORDEREVENTS_MANAGEMENT_IP", "127.0.0.1")!,
                Location(o));
            return new BrokerConfigureCommand(new ProcessRunner(), output, log).RunAsync(settings, ct);
        }, ct));
        root.Subcommands.Add(configure);

        // broker-pre-upgrade
        var backupDir = StringOption("--backup-dir", "ORDEREVENTS_BACKUP_DIR", "Parent folder of the backup. Default: %ProgramData%\\OrderEvents\\broker-backup.", null);
        var preUpgrade = new Command("broker-pre-upgrade", "Administrator: checks the upgrade window, enables stable feature flags, stops RabbitMQ and copies its data directory. Deletes nothing.")
        {
            backupDir, rabbitDir, rabbitBase, serviceName, timeout,
        };
        preUpgrade.SetAction((p, ct) => Execute(p, verbose, log =>
        {
            var o = new Reader(p, environment, installerConfig, log);
            var settings = new BrokerPreUpgradeSettings(o.String(backupDir, "ORDEREVENTS_BACKUP_DIR", null), DefaultManagementPort, Location(o));
            return new BrokerPreUpgradeCommand(new ProcessRunner(), output, log).RunAsync(settings, ct);
        }, ct));
        root.Subcommands.Add(preUpgrade);

        // status
        var status = new Command("status", "Read-only diagnostics: broker, alarms, vhost, exchanges, queues, consumers, DLQ counts. Exit 0 healthy, 7 degraded.")
        {
            host, managementPort, adminUser, adminPasswordEnv,
        };
        status.SetAction((p, ct) => Execute(p, verbose, async log =>
        {
            var o = new Reader(p, environment, installerConfig, log);
            var settings = new StatusSettings(o.String(host, "ORDEREVENTS_HOST", "localhost")!, o.Port(managementPort, "ORDEREVENTS_MANAGEMENT_PORT", DefaultManagementPort), Admin(o));
            using var factory = new HttpManagementClientFactory(settings.Host, settings.ManagementPort, TimeSpan.FromSeconds(30));
            return await new StatusCommand(factory, new CredentialStoreSecretStore(), environment, output, log).RunAsync(settings, ct).ConfigureAwait(false);
        }, ct));
        root.Subcommands.Add(status);

        // support-user
        var name = new Option<string>("--name") { Description = "Broker user name for dashboard access, e.g. support-example.", Required = true };
        var showPassword = new Option<bool>("--show-password") { Description = "Print the newly generated password ONCE on the console (never logged, never stored)." };
        var rotate = new Option<bool>("--rotate-password") { Description = "Generate a new password for an existing support user." };
        var supportUser = new Command("support-user", "Creates/updates a dashboard user tagged 'monitoring' with no AMQP rights on the orderevents vhost.")
        {
            name, showPassword, rotate, host, managementPort, adminUser, adminPasswordEnv,
        };
        supportUser.SetAction((p, ct) => Execute(p, verbose, async log =>
        {
            var o = new Reader(p, environment, installerConfig, log);
            var settings = new SupportUserSettings(p.GetValue(name)!, p.GetValue(showPassword), p.GetValue(rotate), Admin(o));
            using var factory = new HttpManagementClientFactory(o.String(host, "ORDEREVENTS_HOST", "localhost")!, o.Port(managementPort, "ORDEREVENTS_MANAGEMENT_PORT", DefaultManagementPort), TimeSpan.FromSeconds(30));
            return await new SupportUserCommand(factory, new CredentialStoreSecretStore(), new RandomPasswordGenerator(), environment, output, log).RunAsync(settings, ct).ConfigureAwait(false);
        }, ct));
        root.Subcommands.Add(supportUser);

        return root;

        AdminOptions Admin(Reader o) => new(
            o.String(host, "ORDEREVENTS_HOST", "localhost")!,
            o.String(adminUser, "ORDEREVENTS_ADMIN_USER", null),
            o.String(adminPasswordEnv, "ORDEREVENTS_ADMIN_PASSWORD_ENV", null));

        BrokerLocationOptions Location(Reader o) => new(
            o.String(rabbitDir, "ORDEREVENTS_RABBITMQ_DIR", null),
            o.String(rabbitBase, "ORDEREVENTS_RABBITMQ_BASE", null),
            o.String(serviceName, "ORDEREVENTS_RABBITMQ_SERVICE", "RabbitMQ")!,
            TimeSpan.FromSeconds(o.Int(timeout, "ORDEREVENTS_TIMEOUT_SECONDS", 180, 10, 3600)));
    }

    /// <summary>Uniform error handling: support-oriented message, mapped exit code, full exception in the log file.</summary>
    internal static async Task<int> Execute(ParseResult parse, Option<bool> verbose, Func<ILogger, Task<int>> body, CancellationToken ct)
    {
        var logger = ToolLogging.Create(parse.GetValue(verbose), out var logFile);
        try
        {
            logger.Debug("Log file {LogFile}", logFile ?? "(disabled: log directory not writable)");
            logger.Information("{Tool} {Version} command {Command}", ServiceNames.Provisioning, ToolMetadata.ProductVersion, parse.CommandResult.Command.Name);
            return await body(logger).ConfigureAwait(false);
        }
        catch (ProvisioningException ex)
        {
            logger.Error(ex.InnerException, "FAILED: {What} | Likely cause: {Cause} | What to do: {Action} | Exit code {ExitCode}", ex.What, ex.Cause, ex.Action, ex.ExitCode);
            return ex.ExitCode;
        }
        catch (UnauthorizedAccessException ex)
        {
            logger.Error(ex, "FAILED: access denied ({Reason}) | Likely cause: the command needs administrator rights for {Root} | What to do: run it from an elevated prompt | Exit code {ExitCode}", ex.Message, Deployment.Root, ExitCodes.InsufficientPrivileges);
            return ExitCodes.InsufficientPrivileges;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            logger.Warning("Cancelled by the user; the broker may be partially provisioned. Re-run the same command to complete it (it is idempotent)");
            return ExitCodes.Unexpected;
        }
        catch (Exception ex)
        {
            logger.Fatal(ex, "FAILED with an unexpected error ({ErrorType}: {Reason}). Send the log file to support. Exit code {ExitCode}", ex.GetType().Name, ex.Message, ExitCodes.Unexpected);
            return ExitCodes.Unexpected;
        }
        finally
        {
            await ((IAsyncDisposable)logger).DisposeAsync().ConfigureAwait(false);
        }
    }

    private static Option<string?> StringOption(string name, string env, string description, string? defaultValue) =>
        new(name) { Description = $"{description} Env: {env}." + (defaultValue is null ? string.Empty : $" Default: {defaultValue}.") };

    private static Option<int?> PortOption(string name, string env, string description, int defaultValue) =>
        new(name) { Description = $"{description} Env: {env}. Default: {defaultValue}." };

    /// <summary>
    /// Command line value, else environment variable, else the installed value from
    /// config\installer.ini (so support commands use the ports chosen at install time), else default.
    /// </summary>
    internal sealed class Reader(ParseResult parse, Func<string, string?> environment, Func<IReadOnlyDictionary<string, string>> installerConfig, ILogger log)
    {
        /// <summary>Environment variable => installer.ini key (docs/PLAN.md §3.3).</summary>
        private static readonly Dictionary<string, string> IniKeys = new(StringComparer.Ordinal)
        {
            ["ORDEREVENTS_HOST"] = "RabbitMq:Host",
            ["ORDEREVENTS_AMQP_PORT"] = "RabbitMq:AmqpPort",
            ["ORDEREVENTS_MANAGEMENT_PORT"] = "RabbitMq:ManagementPort",
            ["ORDEREVENTS_HTTP_PORT"] = "PublisherApi:HttpPort",
        };

        public string? String(Option<string?> option, string env, string? defaultValue)
        {
            if (parse.GetResult(option) is { Implicit: false })
            {
                return parse.GetValue(option);
            }

            return environment(env) ?? FromInstallerIni(option.Name, env) ?? defaultValue;
        }

        public int Port(Option<int?> option, string env, int defaultValue) => Int(option, env, defaultValue, int.MinValue, int.MaxValue);

        public int Int(Option<int?> option, string env, int defaultValue, int min, int max)
        {
            int value;
            if (parse.GetValue(option) is { } fromCli)
            {
                value = fromCli;
            }
            else if (environment(env) is { Length: > 0 } raw)
            {
                if (!int.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out value))
                {
                    throw ProvisioningException.InvalidArguments($"Environment variable {env}='{raw}' is not a number.", $"Set {env} to a whole number or pass {option.Name}.");
                }
            }
            else if (FromInstallerIni(option.Name, env) is { } fromIni)
            {
                if (!int.TryParse(fromIni, NumberStyles.None, CultureInfo.InvariantCulture, out value))
                {
                    throw ProvisioningException.InvalidArguments(
                        $"{IniKeys[env]}='{fromIni}' in {InstallerIni.DefaultPath} is not a number.",
                        $"Repair the installation (it rewrites installer.ini) or pass {option.Name}.");
                }
            }
            else
            {
                value = defaultValue;
            }

            if (value < min || value > max)
            {
                throw ProvisioningException.InvalidArguments($"{option.Name} {value} is out of range {min}..{max}.", $"Pass a value between {min} and {max}.");
            }

            return value;
        }

        private string? FromInstallerIni(string optionName, string env)
        {
            if (!IniKeys.TryGetValue(env, out var key) || !installerConfig().TryGetValue(key, out var value) || value.Length == 0)
            {
                return null;
            }

            log.Information("{Option} = {Value} taken from {Source} ({Key})", optionName, value, InstallerIni.DefaultPath, key);
            return value;
        }
    }
}

/// <summary>Minimal reader of config\installer.ini written by the MSI IniFile table ("Section:Key" => value).</summary>
internal static class InstallerIni
{
    public static string DefaultPath => Path.Combine(Deployment.ConfigDirectory, Deployment.InstallerConfigFile);

    public static IReadOnlyDictionary<string, string> Load(string path)
    {
        try
        {
            return File.Exists(path) ? Parse(File.ReadAllLines(path)) : new Dictionary<string, string>();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            // Unreadable: behave as if not installed; explicit options and defaults still work.
            return new Dictionary<string, string>();
        }
    }

    public static IReadOnlyDictionary<string, string> Parse(IEnumerable<string> lines)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var section = string.Empty;
        foreach (var raw in lines)
        {
            var line = raw.Trim();
            if (line.Length == 0 || line[0] is ';' or '#')
            {
                continue;
            }

            if (line[0] == '[' && line[^1] == ']')
            {
                section = line[1..^1].Trim();
                continue;
            }

            var eq = line.IndexOf('=', StringComparison.Ordinal);
            if (eq > 0)
            {
                result[section + ":" + line[..eq].Trim()] = line[(eq + 1)..].Trim().Trim('"');
            }
        }

        return result;
    }
}
