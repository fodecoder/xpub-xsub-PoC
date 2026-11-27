using System.Security.AccessControl;
using System.Security.Cryptography;
using System.Security.Principal;
using OrderEvents.Contracts;
using OrderEvents.Messaging.Security;

namespace OrderEvents.Provisioning.Security;

/// <summary>Seam over <see cref="CredentialStore"/> so provisioning logic is testable without DPAPI/ACLs.</summary>
internal interface ISecretStore
{
    bool Exists(string user);

    BrokerCredential Read(string user);

    void Write(BrokerCredential credential, IReadOnlyList<string> readers);

    /// <summary>True when the file ACL grants exactly SYSTEM, Administrators and <paramref name="readers"/>.</summary>
    bool HasExactReaders(string user, IReadOnlyList<string> readers);

    void Delete(string user);

    /// <summary>True when the Windows account exists (checked before any broker change).</summary>
    bool AccountExists(string account);
}

internal sealed class CredentialStoreSecretStore : ISecretStore
{
    public bool Exists(string user) => CredentialStore.Exists(user);

    public BrokerCredential Read(string user) => CredentialStore.Read(user);

    public void Write(BrokerCredential credential, IReadOnlyList<string> readers) => CredentialStore.Write(credential, readers);

    public void Delete(string user)
    {
        var path = CredentialStore.PathFor(user);
        if (File.Exists(path))
        {
            File.Delete(path);
        }
    }

    public bool HasExactReaders(string user, IReadOnlyList<string> readers)
    {
        var expected = new HashSet<SecurityIdentifier>
        {
            new(WellKnownSidType.LocalSystemSid, null),
            new(WellKnownSidType.BuiltinAdministratorsSid, null),
        };
        foreach (var reader in readers)
        {
            expected.Add(Resolve(reader));
        }

        var rules = new FileInfo(CredentialStore.PathFor(user))
            .GetAccessControl()
            .GetAccessRules(includeExplicit: true, includeInherited: true, typeof(SecurityIdentifier))
            .OfType<FileSystemAccessRule>()
            .ToList();
        if (rules.Any(r => r.IsInherited || r.AccessControlType != AccessControlType.Allow))
        {
            return false;
        }

        var actual = rules.Select(r => (SecurityIdentifier)r.IdentityReference).ToHashSet();
        return actual.SetEquals(expected);
    }

    public bool AccountExists(string account)
    {
        try
        {
            _ = new NTAccount(account).Translate(typeof(SecurityIdentifier));
            return true;
        }
        catch (IdentityNotMappedException)
        {
            return false;
        }
    }

    private static SecurityIdentifier Resolve(string account)
    {
        try
        {
            return (SecurityIdentifier)new NTAccount(account).Translate(typeof(SecurityIdentifier));
        }
        catch (IdentityNotMappedException ex)
        {
            throw new ProvisioningException(
                ExitCodes.InvalidArguments,
                $"Windows account '{account}' does not exist on this machine.",
                "With --accounts service the Windows services must be installed before provisioning (their virtual account NT SERVICE\\<name> is created with the service).",
                "Install the OrderEvents services first, or use --accounts current-user (console demo) or --accounts none (SYSTEM and Administrators only).",
                ex);
        }
    }
}

internal enum AccountMode
{
    /// <summary>Readers are the virtual accounts of the Windows services (production).</summary>
    Service,

    /// <summary>Reader is the interactive user (console demo, development).</summary>
    CurrentUser,

    /// <summary>Only SYSTEM and Administrators (services running as LocalSystem, or ACL set later).</summary>
    None,
}

internal static class CredentialReaders
{
    public static AccountMode Parse(string? raw) => raw?.Trim().ToLowerInvariant() switch
    {
        null or "" or "service" => AccountMode.Service,
        "current-user" => AccountMode.CurrentUser,
        "none" => AccountMode.None,
        _ => throw ProvisioningException.InvalidArguments(
            $"Value '{raw}' is not valid for --accounts.", "Use one of: service, current-user, none."),
    };

    public static IReadOnlyList<string> ForPublisher(AccountMode mode, string currentUser) =>
        For(mode, ServiceNames.PublisherApi, currentUser);

    public static IReadOnlyList<string> ForConsumer(AccountMode mode, string consumer, string currentUser) =>
        For(mode, ServiceNames.ForConsumer(consumer), currentUser);

    /// <summary>
    /// Admin credential: never readable by a service. In current-user mode the interactive user
    /// must be able to read it back, otherwise a non-elevated demo could not run twice.
    /// </summary>
    public static IReadOnlyList<string> ForAdmin(AccountMode mode, string currentUser) =>
        mode == AccountMode.CurrentUser ? [currentUser] : [];

    private static IReadOnlyList<string> For(AccountMode mode, string serviceName, string currentUser) => mode switch
    {
        AccountMode.Service => ["NT SERVICE\\" + serviceName],
        AccountMode.CurrentUser => [currentUser],
        _ => [],
    };
}

internal interface IPasswordGenerator
{
    string Generate();
}

/// <summary>48 characters from a 62-symbol alphabet (~285 bits), CSPRNG, no ambiguity with shell/INI quoting.</summary>
internal sealed class RandomPasswordGenerator : IPasswordGenerator
{
    public const int Length = 48;
    private const string Alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    public string Generate() => RandomNumberGenerator.GetString(Alphabet, Length);
}
