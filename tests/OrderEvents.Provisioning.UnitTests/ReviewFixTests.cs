using System.Security.AccessControl;
using System.Security.Principal;
using OrderEvents.Provisioning.Cli;
using OrderEvents.Provisioning.Provision;
using OrderEvents.Provisioning.Security;
using Serilog.Core;
using Xunit;

namespace OrderEvents.Provisioning.UnitTests;

public class MachineFolderTests
{
    private static readonly SecurityIdentifier Users = new(WellKnownSidType.BuiltinUsersSid, null);

    [Fact]
    public void Trusted_owners()
    {
        Assert.True(MachineFolders.IsTrustedOwner(new SecurityIdentifier(WellKnownSidType.LocalSystemSid, null), _ => null));
        Assert.True(MachineFolders.IsTrustedOwner(new SecurityIdentifier(WellKnownSidType.BuiltinAdministratorsSid, null), _ => null));
        Assert.True(MachineFolders.IsTrustedOwner(new SecurityIdentifier("S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464"), _ => null));
        Assert.False(MachineFolders.IsTrustedOwner(Users, _ => null));
        Assert.False(MachineFolders.IsTrustedOwner(WindowsIdentity.GetCurrent().User!, _ => @"PC\someone"));
    }

    [Fact]
    public void Only_our_own_service_accounts_are_trusted_among_service_sids()
    {
        var serviceSid = new SecurityIdentifier("S-1-5-80-1-2-3-4-5");
        Assert.True(MachineFolders.IsTrustedOwner(serviceSid, _ => @"NT SERVICE\OrderEvents.Billing"));
        Assert.False(MachineFolders.IsTrustedOwner(serviceSid, _ => @"NT SERVICE\Spooler"));
        // A regular user SID that "translates" to a lookalike name is still not a service SID.
        Assert.False(MachineFolders.IsTrustedOwner(new SecurityIdentifier("S-1-5-21-1-2-3-1001"), _ => @"NT SERVICE\OrderEvents.Billing"));
    }

    [Fact]
    public void Admin_only_security_is_protected_and_grants_only_system_and_administrators()
    {
        var security = MachineFolders.AdminOnlySecurity();
        Assert.True(security.AreAccessRulesProtected);
        var sids = security.GetAccessRules(true, true, typeof(SecurityIdentifier)).OfType<FileSystemAccessRule>()
            .Select(r => ((SecurityIdentifier)r.IdentityReference).Value).Order(StringComparer.Ordinal).ToList();
        Assert.Equal(["S-1-5-18", "S-1-5-32-544"], sids);
        Assert.True(MachineFolders.HasAdminOnlyAccess(security));
        Assert.False(MachineFolders.HasAdminOnlyAccess(new DirectorySecurity()));
    }

    [Fact]
    public void New_backup_directory_is_created_with_admin_only_acl_and_squatted_one_is_refused()
    {
        var root = Path.Combine(Path.GetTempPath(), "oe-prov-test-" + Guid.NewGuid().ToString("N"));
        var created = Path.Combine(root, "new");
        try
        {
            Directory.CreateDirectory(root);
            MachineFolders.EnsureAdminOnlyDirectory(created, Logger.None);
            var acl = new DirectoryInfo(created).GetAccessControl(AccessControlSections.Access);
            Assert.True(MachineFolders.HasAdminOnlyAccess(acl));

            // `root` is owned by the (non-admin) test user: exactly the squatting case.
            var ex = Assert.Throws<ProvisioningException>(() => MachineFolders.EnsureAdminOnlyDirectory(root, Logger.None));
            Assert.Equal(ExitCodes.InsufficientPrivileges, ex.ExitCode);
        }
        finally
        {
            // The test user cannot delete the admin-only folder; leave it to the temp cleanup.
            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }

    [Fact]
    public void Root_created_by_a_regular_user_fails_with_exit_8_and_names_the_owner()
    {
        var root = Path.Combine(Path.GetTempPath(), "oe-prov-squat-" + Guid.NewGuid().ToString("N"));
        try
        {
            Directory.CreateDirectory(Path.Combine(root, "secrets"));
            var ex = Assert.Throws<ProvisioningException>(() => MachineFolders.VerifyOwnership(root, Logger.None));
            Assert.Equal(ExitCodes.InsufficientPrivileges, ex.ExitCode);
            Assert.Contains(WindowsIdentity.GetCurrent().Name, ex.What, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("takeown", ex.Action, StringComparison.Ordinal);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public void Missing_root_passes() =>
        MachineFolders.VerifyOwnership(Path.Combine(Path.GetTempPath(), "oe-prov-none-" + Guid.NewGuid().ToString("N")), Logger.None);

    [Fact]
    public void Paths_to_check_include_children_and_files_in_config_and_secrets()
    {
        var root = Path.Combine(Path.GetTempPath(), "oe-prov-paths-" + Guid.NewGuid().ToString("N"));
        try
        {
            Directory.CreateDirectory(Path.Combine(root, "secrets"));
            Directory.CreateDirectory(Path.Combine(root, "logs", "OrderEvents.Billing"));
            File.WriteAllText(Path.Combine(root, "secrets", "x.cred"), "x");
            var paths = MachineFolders.PathsToCheck(root).Select(p => Path.GetRelativePath(root, p)).ToList();
            Assert.Equal([".", "secrets", Path.Combine("secrets", "x.cred"), "logs"], paths);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }
}

public class InstallerIniTests
{
    private static readonly IReadOnlyDictionary<string, string> Ini = InstallerIni.Parse(
    [
        "; written by the MSI",
        "[RabbitMq]",
        "Host=localhost",
        "AmqpPort = 70000",
        "ManagementPort=15999",
        "[PublisherApi]",
        "HttpPort=\"5081\"",
    ]);

    private static async Task<int> Run(Dictionary<string, string?> env, params string[] args)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();
        return await CommandLine.RunAsync(args, name => env.GetValueOrDefault(name), output, error, () => Ini);
    }

    [Fact]
    public void Parse_reads_sections_and_strips_quotes()
    {
        Assert.Equal("15999", Ini["RabbitMq:ManagementPort"]);
        Assert.Equal("5081", Ini["PublisherApi:HttpPort"]);
        Assert.Equal("70000", Ini["rabbitmq:amqpport"]);
    }

    [Fact]
    public async Task Installed_value_is_used_when_neither_option_nor_environment_is_given() =>
        // 70000 from installer.ini reaches the range check: proof it was used.
        Assert.Equal(ExitCodes.PortInvalidOrInUse, await Run([], "preflight", "--management-port", "59991", "--http-port", "59992"));

    [Fact]
    public async Task Command_line_and_environment_win_over_installer_ini()
    {
        Assert.Equal(ExitCodes.Ok, await Run([], "preflight", "--amqp-port", "59990", "--management-port", "59991", "--http-port", "59992"));
        Assert.Equal(ExitCodes.Ok, await Run(new() { ["ORDEREVENTS_AMQP_PORT"] = "59990" }, "preflight", "--management-port", "59991", "--http-port", "59992"));
    }
}

public class ServiceAccountTests
{
    [Fact]
    public void Missing_consumer_service_account_names_the_consumer_and_the_fix()
    {
        var secrets = new FakeSecretStore();
        secrets.MissingAccounts.Add(@"NT SERVICE\OrderEvents.Billing");
        var desired = DesiredState.For(["billing", "audit"], [], AccountMode.Service, "x", false, false);

        var ex = Assert.Throws<ProvisioningException>(() => ProvisionCommand.RequireReaderAccounts(desired, secrets));
        Assert.Equal(ExitCodes.InvalidArguments, ex.ExitCode);
        Assert.Contains("consumer 'billing'", ex.What, StringComparison.Ordinal);
        Assert.DoesNotContain("audit", ex.What, StringComparison.Ordinal);
        Assert.Contains("Install the feature or remove it from --consumers", ex.Action, StringComparison.Ordinal);
    }

    [Fact]
    public void All_accounts_present_passes()
    {
        var desired = DesiredState.For(["billing"], [], AccountMode.Service, "x", false, false);
        ProvisionCommand.RequireReaderAccounts(desired, new FakeSecretStore());
    }
}
