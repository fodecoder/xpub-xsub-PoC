using System.Security.AccessControl;
using System.Security.Principal;
using OrderEvents.Contracts;
using Serilog;

namespace OrderEvents.Provisioning.Security;

/// <summary>
/// Protection of %ProgramData%\OrderEvents. %ProgramData% lets any local user create folders, so
/// a non-admin could pre-create ("squat") OrderEvents\secrets or \broker-backup with an ACL they
/// control before the first install, and later read secrets or broker data written there.
/// </summary>
internal static class MachineFolders
{
    /// <summary>NT SERVICE\TrustedInstaller (well known, not in WellKnownSidType).</summary>
    private static readonly SecurityIdentifier TrustedInstaller = new("S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464");
    private static readonly SecurityIdentifier LocalSystem = new(WellKnownSidType.LocalSystemSid, null);
    private static readonly SecurityIdentifier Administrators = new(WellKnownSidType.BuiltinAdministratorsSid, null);

    /// <summary>Owner is trusted when it is SYSTEM, Administrators, TrustedInstaller or one of our own service accounts.</summary>
    internal static bool IsTrustedOwner(SecurityIdentifier owner, Func<SecurityIdentifier, string?> translate)
    {
        if (owner == LocalSystem || owner == Administrators || owner == TrustedInstaller)
        {
            return true;
        }

        // Services (NT SERVICE\OrderEvents.*, SID S-1-5-80-...) create their own log/data folders;
        // an ordinary user can never own an object as a service SID.
        return owner.Value.StartsWith("S-1-5-80-", StringComparison.Ordinal) &&
               translate(owner) is { } name &&
               name.StartsWith(@"NT SERVICE\OrderEvents.", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Paths checked: the root, its standard children and the files directly inside config and secrets.</summary>
    internal static IEnumerable<string> PathsToCheck(string root)
    {
        if (!Directory.Exists(root))
        {
            yield break;
        }

        yield return root;
        foreach (var child in new[] { "config", "secrets", "logs", "data", "broker-backup" })
        {
            var dir = Path.Combine(root, child);
            if (!Directory.Exists(dir))
            {
                continue;
            }

            yield return dir;
            if (child is "config" or "secrets")
            {
                foreach (var file in Directory.EnumerateFiles(dir))
                {
                    yield return file;
                }
            }
        }
    }

    /// <summary>Fails with exit code 8 when a folder/file under the machine root has an untrusted owner.</summary>
    public static void VerifyRootOwnership(ILogger log)
    {
        if (Environment.GetEnvironmentVariable(Deployment.RootEnvironmentVariable) is { Length: > 0 } custom)
        {
            log.Information("Ownership check of the machine folder skipped: {Variable} overrides the root ({Root}, development/demo)", Deployment.RootEnvironmentVariable, custom);
            return;
        }

        VerifyOwnership(Deployment.Root, log);
    }

    internal static void VerifyOwnership(string root, ILogger log)
    {
        var untrusted = new List<string>();
        foreach (var path in PathsToCheck(root))
        {
            SecurityIdentifier? owner;
            try
            {
                owner = (File.Exists(path)
                        ? (FileSystemSecurity)new FileInfo(path).GetAccessControl(AccessControlSections.Owner)
                        : new DirectoryInfo(path).GetAccessControl(AccessControlSections.Owner))
                    .GetOwner(typeof(SecurityIdentifier)) as SecurityIdentifier;
            }
            catch (UnauthorizedAccessException)
            {
                // Unreadable to us means it is not an object a regular user controls; secrets are
                // protected this way by design. Not a squatting indicator.
                log.Debug("Owner of {Path} not readable by this account; skipped", path);
                continue;
            }

            if (owner is null || !IsTrustedOwner(owner, Translate))
            {
                untrusted.Add($"{path} (owner: {(owner is null ? "unknown" : Translate(owner) ?? owner.Value)})");
            }
        }

        if (untrusted.Count == 0)
        {
            log.Information("Ownership of {Root} verified (SYSTEM, Administrators, TrustedInstaller or OrderEvents services)", root);
            return;
        }

        foreach (var item in untrusted)
        {
            log.Error("Untrusted owner: {Item}", item);
        }

        throw new ProvisioningException(
            ExitCodes.InsufficientPrivileges,
            $"{untrusted.Count} item(s) under {root} are owned by an account that is not SYSTEM, Administrators or an OrderEvents service: {string.Join("; ", untrusted)}.",
            "The folder was created by a regular user before OrderEvents was installed (possible attempt to read secrets), or copied from another machine.",
            $"As administrator, check the content, then delete '{root}' (or take ownership: 'takeown /F \"{root}\" /R /A' and reset the ACL) and run the setup again.");
    }

    /// <summary>
    /// Creates (or validates) a directory whose DACL is protected and grants only SYSTEM and
    /// Administrators, inherited by everything created inside. An existing directory with a
    /// trusted owner gets its DACL reset; an untrusted owner is refused (exit 8).
    /// </summary>
    public static void EnsureAdminOnlyDirectory(string path, ILogger log)
    {
        var info = new DirectoryInfo(path);
        if (!info.Exists)
        {
            if (info.Parent is { Exists: false } parent)
            {
                Directory.CreateDirectory(parent.FullName);
            }

            // Created with the final DACL: never readable with inherited (Users: read) rights.
            info.Create(AdminOnlySecurity());
            log.Information("Created {Directory} accessible only by SYSTEM and Administrators", path);
            return;
        }

        var current = info.GetAccessControl(AccessControlSections.Owner | AccessControlSections.Access);
        var owner = current.GetOwner(typeof(SecurityIdentifier)) as SecurityIdentifier;
        if (owner is null || !IsTrustedOwner(owner, Translate))
        {
            throw new ProvisioningException(
                ExitCodes.InsufficientPrivileges,
                $"'{path}' already exists and is owned by {(owner is null ? "an unknown account" : Translate(owner) ?? owner.Value)}.",
                "Backups must not be written into a folder another account controls (it could read the copied broker data).",
                $"As administrator, inspect and delete '{path}', or pass --backup-dir with a new folder, then retry.");
        }

        if (!HasAdminOnlyAccess(current))
        {
            info.SetAccessControl(AdminOnlySecurity());
            log.Warning("Reset the ACL of {Directory} to SYSTEM and Administrators only (it was broader)", path);
        }
    }

    internal static bool HasAdminOnlyAccess(DirectorySecurity security)
    {
        if (!security.AreAccessRulesProtected)
        {
            return false;
        }

        return security.GetAccessRules(true, true, typeof(SecurityIdentifier))
            .OfType<FileSystemAccessRule>()
            .All(r => r.AccessControlType == AccessControlType.Deny ||
                      (SecurityIdentifier)r.IdentityReference == LocalSystem ||
                      (SecurityIdentifier)r.IdentityReference == Administrators);
    }

    internal static DirectorySecurity AdminOnlySecurity()
    {
        var security = new DirectorySecurity();
        security.SetAccessRuleProtection(isProtected: true, preserveInheritance: false);
        if (Broker.Elevation.IsElevated())
        {
            // Only an elevated token may assign the Administrators group as owner; unelevated
            // (unit tests) the creator stays owner.
            security.SetOwner(Administrators);
        }

        const InheritanceFlags inherit = InheritanceFlags.ContainerInherit | InheritanceFlags.ObjectInherit;
        security.AddAccessRule(new FileSystemAccessRule(LocalSystem, FileSystemRights.FullControl, inherit, PropagationFlags.None, AccessControlType.Allow));
        security.AddAccessRule(new FileSystemAccessRule(Administrators, FileSystemRights.FullControl, inherit, PropagationFlags.None, AccessControlType.Allow));
        return security;
    }

    private static string? Translate(SecurityIdentifier sid)
    {
        try
        {
            return sid.Translate(typeof(NTAccount)).Value;
        }
        catch (IdentityNotMappedException)
        {
            return null;
        }
    }
}
