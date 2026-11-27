using System.Runtime.Versioning;
using System.Security.AccessControl;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text;
using System.Text.Json;
using OrderEvents.Contracts;

namespace OrderEvents.Messaging.Security;

/// <summary>A broker user and its password. Never log <see cref="Password"/>.</summary>
public sealed record BrokerCredential(string UserName, string Password)
{
    public override string ToString() => $"BrokerCredential {{ UserName = {UserName}, Password = *** }}";
}

/// <summary>
/// Stores broker passwords in %ProgramData%\OrderEvents\secrets\&lt;user&gt;.cred.
/// Protection = DPAPI (LocalMachine scope) + a file ACL limited to the given accounts
/// (typically "NT SERVICE\&lt;service&gt;"), SYSTEM and Administrators. See docs/adr/0004.
/// Known limit: LocalMachine DPAPI can be decrypted by any process on the machine, so the
/// ACL is the real access control; the encryption only protects copies of the file
/// (backups, accidental sharing) taken off the machine.
/// </summary>
[SupportedOSPlatform("windows")]
public static class CredentialStore
{
    // Entropy is not a secret; it scopes the blob to this application so a generic
    // DPAPI decrypt by another tool does not accidentally succeed.
    private static readonly byte[] Entropy = Encoding.UTF8.GetBytes("OrderEvents.BrokerCredential.v1");

    public static string PathFor(string userName) => Deployment.CredentialFile(userName);

    public static bool Exists(string userName) => File.Exists(PathFor(userName));

    public static BrokerCredential Read(string userName)
    {
        var path = PathFor(userName);
        if (!File.Exists(path))
        {
            throw new FileNotFoundException(
                $"Credential file for broker user '{userName}' not found. Run 'OrderEvents.Provisioning provision' as administrator.",
                path);
        }

        var clear = ProtectedData.Unprotect(File.ReadAllBytes(path), Entropy, DataProtectionScope.LocalMachine);
        try
        {
            var credential = JsonSerializer.Deserialize(clear, CredentialJsonContext.Default.BrokerCredential)
                ?? throw new InvalidDataException($"Credential file '{path}' is empty.");
            if (!string.Equals(credential.UserName, userName, StringComparison.Ordinal))
            {
                throw new InvalidDataException($"Credential file '{path}' belongs to '{credential.UserName}', expected '{userName}'.");
            }

            return credential;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(clear);
        }
    }

    /// <summary>
    /// Writes (or replaces) the credential file and applies a protected ACL.
    /// <paramref name="readers"/> are account names such as "NT SERVICE\OrderEvents.Billing";
    /// an empty list grants read only to SYSTEM and Administrators.
    /// </summary>
    public static void Write(BrokerCredential credential, IEnumerable<string> readers)
    {
        ArgumentNullException.ThrowIfNull(credential);
        ArgumentNullException.ThrowIfNull(readers);

        Directory.CreateDirectory(Deployment.SecretsDirectory);
        var path = PathFor(credential.UserName);
        var clear = JsonSerializer.SerializeToUtf8Bytes(credential, CredentialJsonContext.Default.BrokerCredential);
        byte[] blob;
        try
        {
            blob = ProtectedData.Protect(clear, Entropy, DataProtectionScope.LocalMachine);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(clear);
        }

        // Write to a temp file with the final ACL first, then move: the secret is never
        // readable with inherited (broader) permissions, not even for a moment.
        // The file is created with its final ACL in the same call, and the content goes through that
        // creation handle: the final ACL grants readers only Read, so reopening the file for writing
        // would fail for a non-elevated writer.
        var temp = path + ".tmp";
        File.Delete(temp);
        using (var stream = new FileInfo(temp).Create(
            FileMode.CreateNew, FileSystemRights.Write, FileShare.None, bufferSize: 4096, FileOptions.WriteThrough, BuildSecurity(readers)))
        {
            stream.Write(blob);
        }

        File.Move(temp, path, overwrite: true);
        new FileInfo(path).SetAccessControl(BuildSecurity(readers));
    }

    private static FileSecurity BuildSecurity(IEnumerable<string> readers)
    {
        var security = new FileSecurity();
        security.SetAccessRuleProtection(isProtected: true, preserveInheritance: false);
        security.AddAccessRule(new FileSystemAccessRule(
            new SecurityIdentifier(WellKnownSidType.LocalSystemSid, null), FileSystemRights.FullControl, AccessControlType.Allow));
        security.AddAccessRule(new FileSystemAccessRule(
            new SecurityIdentifier(WellKnownSidType.BuiltinAdministratorsSid, null), FileSystemRights.FullControl, AccessControlType.Allow));
        foreach (var reader in readers.Distinct(StringComparer.OrdinalIgnoreCase))
        {
            // NTAccount resolution throws IdentityNotMappedException if the account does not
            // exist yet (e.g. a virtual service account before ServiceInstall ran).
            var sid = (SecurityIdentifier)new NTAccount(reader).Translate(typeof(SecurityIdentifier));
            security.AddAccessRule(new FileSystemAccessRule(sid, FileSystemRights.Read, AccessControlType.Allow));
        }

        return security;
    }
}

[System.Text.Json.Serialization.JsonSerializable(typeof(BrokerCredential))]
internal sealed partial class CredentialJsonContext : System.Text.Json.Serialization.JsonSerializerContext;
