using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Serilog;

namespace OrderEvents.Provisioning.Preflight;

internal enum BrokerExpectation
{
    /// <summary>Not specified: an existing RabbitMQ on the ports is accepted, a free port too.</summary>
    Any,

    /// <summary>Upgrade/repair: RabbitMQ should already be there.</summary>
    Installed,

    /// <summary>First install: the bundle will install RabbitMQ, so nothing may hold the ports.</summary>
    Absent,
}

internal sealed record PreflightSettings(int AmqpPort, int ManagementPort, int HttpPort, BrokerExpectation Broker);

/// <summary>Read-only checks run by the bundle before installing anything (no system changes).</summary>
internal sealed class PreflightCommand(IPortProbe probe, ILogger log)
{
    public static BrokerExpectation ParseExpectation(string? raw) => raw?.Trim().ToLowerInvariant() switch
    {
        null or "" => BrokerExpectation.Any,
        "installed" => BrokerExpectation.Installed,
        "absent" => BrokerExpectation.Absent,
        _ => throw ProvisioningException.InvalidArguments($"Value '{raw}' is not valid for --broker-expected.", "Use 'installed' or 'absent'."),
    };

    /// <summary>Range and uniqueness; throws exit code 3.</summary>
    public static void ValidatePorts(params (string Name, int Port)[] ports)
    {
        foreach (var (name, port) in ports)
        {
            if (!PortValidator.IsInRange(port))
            {
                throw new ProvisioningException(
                    ExitCodes.PortInvalidOrInUse,
                    $"{name} {port} is not a valid TCP port.",
                    "Ports must be between 1 and 65535.",
                    $"Choose a port between 1 and 65535 for {name}.");
            }
        }

        var duplicate = ports.GroupBy(p => p.Port).FirstOrDefault(g => g.Count() > 1);
        if (duplicate is not null)
        {
            throw new ProvisioningException(
                ExitCodes.PortInvalidOrInUse,
                $"{string.Join(" and ", duplicate.Select(p => p.Name))} use the same port {duplicate.Key}.",
                "Each endpoint needs its own port.",
                "Choose distinct ports.");
        }
    }

    public async Task<int> RunAsync(PreflightSettings s, CancellationToken ct)
    {
        ValidatePorts(("--amqp-port", s.AmqpPort), ("--management-port", s.ManagementPort), ("--http-port", s.HttpPort));
        var problems = new List<string>();

        await CheckBrokerPortAsync("AMQP", s.AmqpPort, s.Broker, probe.IsRabbitMqAmqpAsync, problems, ct).ConfigureAwait(false);
        await CheckBrokerPortAsync("management", s.ManagementPort, s.Broker, probe.IsRabbitMqManagementAsync, problems, ct).ConfigureAwait(false);
        CheckHttpPort(s.HttpPort, problems);

        if (problems.Count == 0)
        {
            log.Information("Preflight passed: AMQP {AmqpPort}, management {ManagementPort}, HTTP {HttpPort}", s.AmqpPort, s.ManagementPort, s.HttpPort);
            return ExitCodes.Ok;
        }

        foreach (var problem in problems)
        {
            log.Error("Preflight: {Problem}", problem);
        }

        throw new ProvisioningException(
            ExitCodes.PortInvalidOrInUse,
            $"Preflight failed: {problems.Count} port problem(s).",
            "Another program already uses a port chosen for OrderEvents, or the broker state is not the expected one.",
            "Choose different ports in the installer (or stop the other program) and run the setup again.");
    }

    private async Task CheckBrokerPortAsync(
        string kind, int port, BrokerExpectation expectation, Func<int, CancellationToken, Task<bool>> isRabbit, List<string> problems, CancellationToken ct)
    {
        if (!probe.IsInUse(port))
        {
            if (expectation == BrokerExpectation.Installed)
            {
                // Not fatal: the service may simply be stopped; broker-configure/start comes later.
                log.Warning("RabbitMQ is expected to be installed but nothing listens on {Kind} port {Port} (service stopped or different port?)", kind, port);
            }
            else
            {
                log.Information("{Kind} port {Port} is free", kind, port);
            }

            return;
        }

        var owner = Describe(port);
        if (await isRabbit(port, ct).ConfigureAwait(false))
        {
            if (expectation == BrokerExpectation.Absent)
            {
                problems.Add($"{kind} port {port} is used by an existing RabbitMQ ({owner}) but the setup expected no broker. Use the upgrade path or choose another port.");
            }
            else
            {
                log.Information("{Kind} port {Port} is used by RabbitMQ ({Owner}): accepted (broker already installed)", kind, port, owner);
            }

            return;
        }

        problems.Add($"{kind} port {port} is already used by another program ({owner}).");
    }

    private void CheckHttpPort(int port, List<string> problems)
    {
        if (!probe.IsInUse(port))
        {
            log.Information("HTTP port {Port} is free", port);
            return;
        }

        var owner = probe.Owner(port);
        if (owner is { } o && string.Equals(o.Name, ServiceNames.PublisherApi, StringComparison.OrdinalIgnoreCase))
        {
            log.Information("HTTP port {Port} is used by the installed {Service} (PID {Pid}): accepted (upgrade)", port, ServiceNames.PublisherApi, o.Pid);
            return;
        }

        problems.Add($"HTTP port {port} is already used by another program ({Describe(port)}).");
    }

    private string Describe(int port) =>
        probe.Owner(port) is { } o ? $"process '{o.Name}', PID {o.Pid}" : "process not identifiable";
}
