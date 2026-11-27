using System.Security.Cryptography;
using OrderEvents.Contracts;
using OrderEvents.Messaging.Security;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Provision;

internal sealed record ExecutionResult(int Applied, IReadOnlyList<string> Retained, IReadOnlySet<string> RetainedConsumers);

/// <summary>Reads the current state and applies a plan through the management API.</summary>
internal sealed class ProvisionExecutor(IManagementClient client, BrokerCredential admin, ISecretStore secrets, IPasswordGenerator passwords, IAmqpChecks amqp, ILogger log)
{
    public async Task<BrokerSnapshot> ReadSnapshotAsync(DesiredState desired, CancellationToken ct)
    {
        var vhostExists = await client.VhostExistsAsync(desired.VirtualHost, ct).ConfigureAwait(false);
        var users = await client.GetUsersAsync(ct).ConfigureAwait(false);
        var credentials = new Dictionary<string, CredentialStatus>(StringComparer.Ordinal);

        foreach (var user in desired.Users)
        {
            credentials[user.Name] = await CheckCredentialAsync(user.Name, user.CredentialReaders, users.Any(u => u.Name == user.Name), ct).ConfigureAwait(false);
        }

        foreach (var consumer in desired.ConsumersToRemove)
        {
            var name = Topology.UserFor(consumer);
            credentials[name] = secrets.Exists(name) ? CredentialStatus.Matches : CredentialStatus.Missing;
        }

        if (!vhostExists)
        {
            return BrokerSnapshot.Empty with { Users = users, Credentials = credentials };
        }

        return new BrokerSnapshot(
            true,
            await client.GetExchangesAsync(desired.VirtualHost, ct).ConfigureAwait(false),
            await client.GetQueuesAsync(desired.VirtualHost, ct).ConfigureAwait(false),
            await client.GetBindingsAsync(desired.VirtualHost, ct).ConfigureAwait(false),
            users,
            await client.GetPermissionsAsync(desired.VirtualHost, ct).ConfigureAwait(false),
            credentials);
    }

    public async Task<ExecutionResult> ApplyAsync(DesiredState desired, ProvisionPlan plan, CancellationToken ct)
    {
        var vhost = desired.VirtualHost;
        var refusedConsumers = new HashSet<string>(StringComparer.Ordinal);
        var retained = new List<string>(plan.Retained);
        var applied = 0;

        foreach (var action in plan.Actions)
        {
            switch (action)
            {
                case CreateVhost a:
                    await client.PutVhostAsync(a.VirtualHost, "OrderEvents PoC (managed by OrderEvents.Provisioning)", ct).ConfigureAwait(false);
                    break;
                case DeclareExchange a:
                    await client.PutExchangeAsync(vhost, a.Exchange, ct).ConfigureAwait(false);
                    break;
                case DeclareQueue a:
                    await client.PutQueueAsync(vhost, a.Queue, ct).ConfigureAwait(false);
                    break;
                case CreateBinding a:
                    await client.CreateBindingAsync(vhost, a.Binding, ct).ConfigureAwait(false);
                    break;
                case SetUserPassword a:
                    await SetPasswordAsync(a.User, ct).ConfigureAwait(false);
                    break;
                case RewriteCredentialAcl a:
                    secrets.Write(secrets.Read(a.User.Name), a.User.CredentialReaders);
                    break;
                case ClearUserTags a:
                    await client.PutUserAsync(a.User.Name, secrets.Read(a.User.Name).Password, string.Empty, ct).ConfigureAwait(false);
                    break;
                case SetPermissions a:
                    await client.PutPermissionsAsync(vhost, a.User, a.Permission, ct).ConfigureAwait(false);
                    break;
                case DeleteBinding a:
                    await client.DeleteBindingAsync(vhost, a.Binding.Source, a.Binding.Destination, a.Binding.PropertiesKey, ct).ConfigureAwait(false);
                    break;
                case DeleteQueue a:
                {
                    // Authoritative counts from the queue itself, right before the delete: the
                    // management statistics used for planning can lag by several seconds.
                    if (refusedConsumers.Contains(a.Consumer))
                    {
                        // Main queue kept: keep its DLQ too, it is the dead-letter target of the kept queue.
                        continue;
                    }

                    var counts = await amqp.InspectQueueAsync(admin, a.Queue, ct).ConfigureAwait(false);
                    if (counts is null)
                    {
                        break;
                    }

                    if (!a.Force && (counts.Messages > 0 || counts.Consumers > 0))
                    {
                        refusedConsumers.Add(a.Consumer);
                        retained.Add($"Queue '{a.Queue}' of deselected consumer '{a.Consumer}' holds {counts.Messages} ready messages and has {counts.Consumers} consumers: kept. Drain it (re-install the consumer) or re-run with --remove-unselected --force to delete the messages.");
                        log.Warning("Queue {Queue} is not idle ({Messages} ready messages, {Consumers} consumers); it is kept", a.Queue, counts.Messages, counts.Consumers);
                        continue;
                    }

                    if (counts.Messages > 0)
                    {
                        log.Warning(
                            "Deleting queue {Queue} of deselected consumer {Consumer} with {Messages} messages because --force was given: these messages are lost",
                            a.Queue, a.Consumer, counts.Messages);
                    }

                    await client.DeleteQueueAsync(vhost, a.Queue, ct).ConfigureAwait(false);
                    break;
                }

                case DeleteUser a:
                    if (refusedConsumers.Contains(a.Consumer))
                    {
                        continue;
                    }

                    await client.DeleteUserAsync(a.User, ct).ConfigureAwait(false);
                    break;
                case DeleteCredential a:
                    if (refusedConsumers.Contains(a.Consumer))
                    {
                        continue;
                    }

                    secrets.Delete(a.User);
                    break;
                case DeleteGuest:
                    await client.DeleteUserAsync("guest", ct).ConfigureAwait(false);
                    break;
                default:
                    throw new InvalidOperationException("Unknown provisioning action " + action.GetType().Name);
            }

            applied++;
            log.Information("Changed: {Action}", action.Description);
        }

        return new ExecutionResult(applied, retained, refusedConsumers);
    }

    private async Task<CredentialStatus> CheckCredentialAsync(string user, IReadOnlyList<string> readers, bool existsOnBroker, CancellationToken ct)
    {
        if (!secrets.Exists(user))
        {
            return CredentialStatus.Missing;
        }

        BrokerCredential credential;
        try
        {
            credential = secrets.Read(user);
        }
        catch (Exception ex) when (ex is CryptographicException or InvalidDataException or System.Text.Json.JsonException)
        {
            // Corrupt or copied from another machine (LocalMachine DPAPI): regenerate.
            log.Warning(ex, "Credential file of {User} cannot be decrypted; a new password will be generated", user);
            return CredentialStatus.Unreadable;
        }

        if (existsOnBroker)
        {
            switch (await amqp.CheckCredentialAsync(user, credential.Password, ct).ConfigureAwait(false))
            {
                case CredentialCheck.Rejected:
                    log.Warning("The broker rejects the stored password of {User} (broker reset or manual change); it will be reset", user);
                    return CredentialStatus.PasswordMismatch;
                case CredentialCheck.NotVerifiable:
                    log.Debug("Password of {User} not verifiable over AMQP (port closed or no vhost access yet); kept", user);
                    break;
            }
        }

        return secrets.HasExactReaders(user, readers) ? CredentialStatus.Matches : CredentialStatus.ReadersDiffer;
    }

    private async Task SetPasswordAsync(UserSpec user, CancellationToken ct)
    {
        var credential = new BrokerCredential(user.Name, passwords.Generate());

        // Broker first, file second: if the file write fails the next run sees "credential
        // missing" and resets again, so the system converges without manual cleanup.
        await client.PutUserAsync(user.Name, credential.Password, string.Empty, ct).ConfigureAwait(false);
        secrets.Write(credential, user.CredentialReaders);
    }
}
