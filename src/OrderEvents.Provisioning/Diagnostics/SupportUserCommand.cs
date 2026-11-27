using System.Text.RegularExpressions;
using OrderEvents.Contracts;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Provision;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Diagnostics;

internal sealed record SupportUserSettings(string Name, bool ShowPassword, bool RotatePassword, AdminOptions Admin);

/// <summary>
/// Dashboard user for support staff: tag "monitoring" (read-only views of all vhosts, nodes,
/// connections) and vhost permissions "^$" for configure/write/read, which grant access to the
/// orderevents vhost in the UI but no AMQP operation (cannot publish, consume, purge or delete).
/// The password is never stored and never logged; it is printed once only with --show-password
/// (trade-off in docs/adr/0004).
/// </summary>
internal sealed partial class SupportUserCommand(IManagementClientFactory factory, ISecretStore secrets, IPasswordGenerator passwords, Func<string, string?> environment, TextWriter output, ILogger log)
{
    public const string Tag = "monitoring";

    public static Permission SupportPermission { get; } = new(PermissionRules.Nothing, PermissionRules.Nothing, PermissionRules.Nothing);

    public static void ValidateName(string? name)
    {
        if (string.IsNullOrWhiteSpace(name) || !NameRegex().IsMatch(name))
        {
            throw ProvisioningException.InvalidArguments(
                $"Support user name '{name}' is not valid.",
                "Use 3-64 characters: lowercase letters, digits, '.', '_' or '-', e.g. --name support-example.");
        }

        if (name == "guest" || name.StartsWith("orderevents-", StringComparison.Ordinal))
        {
            throw ProvisioningException.InvalidArguments(
                $"'{name}' is reserved for the OrderEvents services or the broker.",
                "Choose a dedicated account name such as support-example.");
        }
    }

    public async Task<int> RunAsync(SupportUserSettings s, CancellationToken ct)
    {
        ValidateName(s.Name);
        var admin = new AdminCredentials(factory, secrets, passwords, environment, log);
        var (client, _) = await admin.ResolveAsync(s.Admin, bootstrap: false, [], ct).ConfigureAwait(false);

        var existing = (await client.GetUsersAsync(ct).ConfigureAwait(false)).FirstOrDefault(u => u.Name == s.Name);
        string? newPassword = null;
        if (existing is null || s.RotatePassword)
        {
            newPassword = passwords.Generate();
            await client.PutUserAsync(s.Name, newPassword, Tag, ct).ConfigureAwait(false);
            log.Information("{Change} support user {User} with tag {Tag}", existing is null ? "Created" : "Rotated password of", s.Name, Tag);
        }
        else if (!existing.Tags.SequenceEqual([Tag]))
        {
            throw new ProvisioningException(
                ExitCodes.InvalidArguments,
                $"Broker user '{s.Name}' exists with tags [{string.Join(",", existing.Tags)}].",
                "Changing tags requires setting the password, which would lock out the current owner of the account.",
                "Re-run with --rotate-password (and --show-password) to turn it into a monitoring user, or choose another name.");
        }
        else
        {
            log.Information("Unchanged: support user {User} (password kept)", s.Name);
        }

        var permissions = await client.GetPermissionsAsync(Topology.VirtualHost, ct).ConfigureAwait(false);
        if (permissions.FirstOrDefault(p => p.User == s.Name)?.Permission != SupportPermission)
        {
            await client.PutPermissionsAsync(Topology.VirtualHost, s.Name, SupportPermission, ct).ConfigureAwait(false);
            log.Information("Changed: read-only dashboard access of {User} to {VirtualHost}", s.Name, Topology.VirtualHost);
        }

        if (newPassword is null)
        {
            output.WriteLine($"Support user '{s.Name}' unchanged. To obtain a new password: support-user --name {s.Name} --rotate-password --show-password");
        }
        else if (s.ShowPassword)
        {
            // Console only, by design: not the logger (the file log is kept for 31 days).
            output.WriteLine($"Support user '{s.Name}' (tag {Tag}). Password (shown once, not stored anywhere):");
            output.WriteLine(newPassword);
        }
        else
        {
            output.WriteLine($"Support user '{s.Name}' ready, password NOT shown and not stored. Re-run with --rotate-password --show-password to get one.");
        }

        return ExitCodes.Ok;
    }

    [GeneratedRegex("^[a-z0-9._-]{3,64}$")]
    private static partial Regex NameRegex();
}
