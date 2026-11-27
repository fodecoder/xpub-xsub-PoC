using System.Net;
using OrderEvents.Contracts;
using OrderEvents.Messaging.Security;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Provision;

internal sealed record AdminOptions(string Host, string? AdminUser, string? AdminPasswordEnvironmentVariable);

/// <summary>
/// Resolves the credential used for management API calls:
/// 1. secrets\orderevents-admin.cred, if the broker accepts it;
/// 2. --admin-user with the password read from the environment variable named by --admin-password-env
///    (never from the command line: it would end up in process listings and installer logs);
/// 3. guest/guest, only when the host is loopback (RabbitMQ refuses guest from remote hosts).
/// With bootstrap enabled, (2) or (3) is only used to create/reset orderevents-admin, whose random
/// password is stored in its .cred file; every later call uses orderevents-admin.
/// </summary>
internal sealed class AdminCredentials(
    IManagementClientFactory factory,
    ISecretStore secrets,
    IPasswordGenerator passwords,
    Func<string, string?> environment,
    ILogger log)
{
    public async Task<(IManagementClient Client, BrokerCredential Credential)> ResolveAsync(
        AdminOptions options, bool bootstrap, IReadOnlyList<string> adminReaders, CancellationToken ct)
    {
        if (secrets.Exists(Topology.AdminUser))
        {
            var stored = ReadStored();
            var client = factory.Create(stored.UserName, stored.Password);
            try
            {
                var me = await client.WhoAmIAsync(ct).ConfigureAwait(false);
                RequireAdministrator(me);
                log.Information("Using stored credential of {User}", stored.UserName);
                return (client, stored);
            }
            catch (ProvisioningException ex) when (ex.ExitCode == ExitCodes.AuthenticationFailed)
            {
                // Typical after the broker data directory was reset: the file is stale.
                log.Warning("The broker rejected the stored credential of {User}; trying the bootstrap credential", stored.UserName);
            }
        }

        foreach (var candidate in BootstrapCandidates(options))
        {
            var client = factory.Create(candidate.UserName, candidate.Password);
            WhoAmI me;
            try
            {
                me = await client.WhoAmIAsync(ct).ConfigureAwait(false);
            }
            catch (ProvisioningException ex) when (ex.ExitCode == ExitCodes.AuthenticationFailed)
            {
                log.Information("Bootstrap user {User} was rejected by the broker", candidate.UserName);
                continue;
            }

            RequireAdministrator(me);
            if (!bootstrap)
            {
                return (client, candidate);
            }

            var admin = candidate.UserName == Topology.AdminUser
                ? candidate
                : new BrokerCredential(Topology.AdminUser, passwords.Generate());
            if (admin != candidate)
            {
                await client.PutUserAsync(admin.UserName, admin.Password, "administrator", ct).ConfigureAwait(false);
                log.Information("Created or reset broker user {User} (administrator) using bootstrap user {BootstrapUser}", admin.UserName, candidate.UserName);
            }

            secrets.Write(admin, adminReaders);
            var adminClient = factory.Create(admin.UserName, admin.Password);
            RequireAdministrator(await adminClient.WhoAmIAsync(ct).ConfigureAwait(false));
            return (adminClient, admin);
        }

        throw new ProvisioningException(
            ExitCodes.AuthenticationFailed,
            "No usable administrator credential for the RabbitMQ management API.",
            $"'{Deployment.CredentialFile(Topology.AdminUser)}' is missing or rejected, and the 'guest' user is disabled or the broker is not on localhost.",
            "Re-run with --admin-user <administrator> --admin-password-env <NAME OF ENV VARIABLE holding the password>.");
    }

    private BrokerCredential ReadStored()
    {
        try
        {
            return secrets.Read(Topology.AdminUser);
        }
        catch (UnauthorizedAccessException ex)
        {
            throw new ProvisioningException(
                ExitCodes.InsufficientPrivileges,
                $"Cannot read '{Deployment.CredentialFile(Topology.AdminUser)}'.",
                "The admin credential is readable only by SYSTEM and Administrators.",
                "Run the command from an elevated prompt (Run as administrator).",
                ex);
        }
    }

    private IEnumerable<BrokerCredential> BootstrapCandidates(AdminOptions options)
    {
        if (!string.IsNullOrEmpty(options.AdminUser))
        {
            if (string.IsNullOrEmpty(options.AdminPasswordEnvironmentVariable))
            {
                throw ProvisioningException.InvalidArguments(
                    "--admin-user requires --admin-password-env.",
                    "Put the password in an environment variable and pass its NAME, e.g. --admin-password-env RABBIT_ADMIN_PASSWORD.");
            }

            var password = environment(options.AdminPasswordEnvironmentVariable);
            if (string.IsNullOrEmpty(password))
            {
                throw ProvisioningException.InvalidArguments(
                    $"Environment variable '{options.AdminPasswordEnvironmentVariable}' (from --admin-password-env) is not set or empty.",
                    "Set the variable in the same process/console before running the tool.");
            }

            yield return new BrokerCredential(options.AdminUser, password);
        }

        if (IsLoopback(options.Host))
        {
            yield return new BrokerCredential("guest", "guest");
        }
    }

    private static void RequireAdministrator(WhoAmI me)
    {
        if (!me.IsAdministrator)
        {
            throw new ProvisioningException(
                ExitCodes.AuthenticationFailed,
                $"Broker user '{me.Name}' is not an administrator.",
                "Provisioning creates users and virtual hosts, which requires the 'administrator' tag.",
                "Use an administrator user with --admin-user / --admin-password-env.");
        }
    }

    internal static bool IsLoopback(string host) =>
        string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase) ||
        (IPAddress.TryParse(host, out var ip) && IPAddress.IsLoopback(ip));
}
