using System.Security.Principal;
using OrderEvents.Contracts;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Provision;

internal sealed record ProvisionSettings(
    string Host,
    int AmqpPort,
    int ManagementPort,
    IReadOnlyList<string> Consumers,
    bool RemoveUnselected,
    bool Force,
    AccountMode Accounts,
    bool DisableGuest,
    AdminOptions Admin);

internal sealed class ProvisionCommand(
    IManagementClientFactory factory,
    ISecretStore secrets,
    IPasswordGenerator passwords,
    Func<string, string?> environment,
    Func<ProvisionSettings, IAmqpChecks> amqpFactory,
    TextWriter output,
    ILogger log)
{
    public async Task<int> RunAsync(ProvisionSettings settings, CancellationToken ct)
    {
        var currentUser = WindowsIdentity.GetCurrent().Name;
        log.Information(
            "Provisioning {VirtualHost} on {ManagementApi}: consumers {Consumers}, accounts {Accounts}, remove unselected {RemoveUnselected}",
            Topology.VirtualHost, factory.BaseAddress, settings.Consumers, settings.Accounts, settings.RemoveUnselected);

        // Fail on unknown Windows accounts before touching the broker.
        var probe = DesiredState.For(settings.Consumers, [], settings.Accounts, currentUser, settings.Force, settings.DisableGuest);
        RequireReaderAccounts(probe, secrets);

        var admin = new AdminCredentials(factory, secrets, passwords, environment, log);
        var (client, adminCredential) = await admin.ResolveAsync(settings.Admin, bootstrap: true, CredentialReaders.ForAdmin(settings.Accounts, currentUser), ct).ConfigureAwait(false);
        var overview = await client.GetOverviewAsync(ct).ConfigureAwait(false);
        log.Information("Connected to RabbitMQ {Version} on node {Node}", overview.RabbitMqVersion, overview.Node);

        var toRemove = Array.Empty<string>() as IReadOnlyList<string>;
        if (settings.RemoveUnselected)
        {
            var discovered = (await client.VhostExistsAsync(Topology.VirtualHost, ct).ConfigureAwait(false)
                    ? await client.GetQueuesAsync(Topology.VirtualHost, ct).ConfigureAwait(false)
                    : [])
                .Select(q => TopologyDefinition.TryGetConsumerFromQueue(q.Name, out var c) ? c : null)
                .OfType<string>();
            toRemove = ConsumerList.Unselected(settings.Consumers, discovered);
        }

        var desired = DesiredState.For(settings.Consumers, toRemove, settings.Accounts, currentUser, settings.Force, settings.DisableGuest);
        var executor = new ProvisionExecutor(client, adminCredential, secrets, passwords, amqpFactory(settings), log);
        var plan = ProvisionPlanner.Plan(desired, await executor.ReadSnapshotAsync(desired, ct).ConfigureAwait(false));

        if (plan.Conflicts.Count > 0)
        {
            foreach (var conflict in plan.Conflicts)
            {
                log.Error("Conflict: {Conflict}", conflict);
            }

            throw new ProvisioningException(
                ExitCodes.BrokerApiError,
                $"{plan.Conflicts.Count} broker object(s) exist with settings that cannot be changed safely; nothing was modified.",
                "The objects were created manually or by an incompatible version.",
                "Read the 'Conflict' lines above, fix the objects in the RabbitMQ dashboard (see runbook), then re-run.");
        }

        foreach (var item in plan.Unchanged)
        {
            log.Information("Unchanged: {Object}", item);
        }

        var result = await executor.ApplyAsync(desired, plan, ct).ConfigureAwait(false);
        foreach (var item in result.Retained)
        {
            log.Warning("Retained: {Reason}", item);
        }

        // Verification: the same planner on the fresh state must find nothing left to do.
        var after = await executor.ReadSnapshotAsync(desired, ct).ConfigureAwait(false);
        var residual = ProvisionPlanner.Plan(desired, after);
        var pending = residual.Actions.Where(a => !IsExpectedRetention(a, result.RetainedConsumers)).ToList();
        if (pending.Count > 0 || residual.Conflicts.Count > 0)
        {
            foreach (var action in pending)
            {
                log.Error("Verification: still pending {Action}", action.Description);
            }

            throw new ProvisioningException(
                ExitCodes.BrokerApiError,
                "Verification after provisioning failed: the broker state does not match the expected topology.",
                "Another process changed the broker concurrently, or the broker silently ignored a change.",
                "Re-run the command; if it fails again collect the log file and 'status' output for support.");
        }

        if (await client.IsPortListenerAsync(settings.AmqpPort, ct).ConfigureAwait(false) is false)
        {
            log.Warning("The broker does not report a listener on AMQP port {AmqpPort}: services configured with this port will not connect. Run broker-configure", settings.AmqpPort);
        }

        WriteSummary(desired, after);
        if (result.Applied == 0)
        {
            log.Information("Provisioning complete: no changes, everything unchanged");
        }
        else
        {
            log.Information("Provisioning complete: {Changes} change(s) applied", result.Applied);
        }

        return ExitCodes.Ok;
    }

    /// <summary>
    /// Every .cred reader must exist. With --accounts service a missing NT SERVICE account means
    /// the feature (Windows service) is not installed: name the consumer so support knows what to do.
    /// </summary>
    internal static void RequireReaderAccounts(DesiredState desired, ISecretStore secrets)
    {
        var problems = new List<string>();
        foreach (var user in desired.Users)
        {
            foreach (var account in user.CredentialReaders.Where(a => !secrets.AccountExists(a)))
            {
                problems.Add(user.Consumer is { } consumer
                    ? $"consumer '{consumer}': Windows account '{account}' does not exist (service {ServiceNames.ForConsumer(consumer)} not installed)"
                    : $"publisher: Windows account '{account}' does not exist (service {ServiceNames.PublisherApi} not installed)");
            }
        }

        if (problems.Count == 0)
        {
            return;
        }

        throw new ProvisioningException(
            ExitCodes.InvalidArguments,
            "Cannot protect the credential files: " + string.Join("; ", problems) + ".",
            "--accounts service grants each .cred file to the virtual account of its Windows service, which exists only after the service is installed.",
            "Install the feature or remove it from --consumers (or run provision after the services are installed; --accounts current-user only for the console demo).");
    }

    /// <summary>Removal steps of a consumer whose queue was kept on purpose (not empty) are not a verification failure.</summary>
    internal static bool IsExpectedRetention(ProvisionAction action, IReadOnlySet<string> retainedConsumers) => action switch
    {
        DeleteQueue a => retainedConsumers.Contains(a.Consumer),
        DeleteUser a => retainedConsumers.Contains(a.Consumer),
        DeleteCredential a => retainedConsumers.Contains(a.Consumer),
        _ => false,
    };

    private void WriteSummary(DesiredState desired, BrokerSnapshot state)
    {
        output.WriteLine();
        output.WriteLine($"Virtual host: {desired.VirtualHost}");
        output.WriteLine($"{"Queue",-34} {"Type",-8} {"Msgs",8} {"Cons",5}  Bound to");
        foreach (var queue in state.Queues.OrderBy(q => q.Name, StringComparer.Ordinal))
        {
            var sources = string.Join(",", state.Bindings.Where(b => b.Destination == queue.Name && b.Source.Length > 0).Select(b => b.Source));
            output.WriteLine($"{queue.Name,-34} {queue.Type,-8} {queue.Messages,8} {queue.Consumers,5}  {sources}");
        }

        output.WriteLine();
        output.WriteLine($"{"User",-28} {"Configure",-32} {"Write",-50} Read");
        foreach (var permission in state.Permissions.OrderBy(p => p.User, StringComparer.Ordinal))
        {
            output.WriteLine($"{permission.User,-28} {permission.Permission.Configure,-32} {permission.Permission.Write,-50} {permission.Permission.Read}");
        }

        output.WriteLine();
        output.WriteLine($"Credential files: {Deployment.SecretsDirectory}");
    }
}
