using Microsoft.Extensions.Options;
using OrderEvents.Contracts;

namespace OrderEvents.Messaging;

/// <summary>Configuration section <c>RabbitMq</c> (see docs/PLAN.md section 3.3).</summary>
public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";

    public string Host { get; set; } = "localhost";

    public int AmqpPort { get; set; } = 5672;

    public int ManagementPort { get; set; } = 15672;

    public string VirtualHost { get; set; } = Topology.VirtualHost;

    /// <summary>
    /// Broker user. When empty, the publisher uses <see cref="Topology.PublisherUser"/> and a consumer
    /// uses <see cref="Topology.UserFor(string)"/>.
    /// </summary>
    public string? UserName { get; set; }

    /// <summary>
    /// Development/test only. In production the password is read from the DPAPI credential file
    /// written by provisioning. Never logged.
    /// </summary>
    public string? Password { get; set; }

    /// <summary>Connection name shown in the management UI; defaults to the service name.</summary>
    public string? ClientProvidedName { get; set; }

    /// <summary>Delay between automatic recovery attempts of an established connection.</summary>
    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Upper bound of the backoff between attempts of the very first connection.</summary>
    public TimeSpan MaxConnectBackoff { get; set; } = TimeSpan.FromSeconds(30);
}

internal sealed class RabbitMqOptionsValidator : IValidateOptions<RabbitMqOptions>
{
    public ValidateOptionsResult Validate(string? name, RabbitMqOptions options)
    {
        var failures = new List<string>();
        if (string.IsNullOrWhiteSpace(options.Host))
        {
            failures.Add("RabbitMq:Host must not be empty.");
        }

        if (!PortValidator.IsInRange(options.AmqpPort))
        {
            failures.Add($"RabbitMq:AmqpPort must be between {PortValidator.MinPort} and {PortValidator.MaxPort}.");
        }

        if (!PortValidator.IsInRange(options.ManagementPort))
        {
            failures.Add($"RabbitMq:ManagementPort must be between {PortValidator.MinPort} and {PortValidator.MaxPort}.");
        }

        if (string.IsNullOrWhiteSpace(options.VirtualHost))
        {
            failures.Add("RabbitMq:VirtualHost must not be empty.");
        }

        if (options.NetworkRecoveryInterval <= TimeSpan.Zero || options.MaxConnectBackoff <= TimeSpan.Zero)
        {
            failures.Add("RabbitMq:NetworkRecoveryInterval and RabbitMq:MaxConnectBackoff must be positive.");
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }
}
