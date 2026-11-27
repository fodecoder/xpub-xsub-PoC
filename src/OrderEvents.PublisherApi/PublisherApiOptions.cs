using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Options;
using OrderEvents.Messaging;

namespace OrderEvents.PublisherApi;

/// <summary>Configuration section <c>PublisherApi</c> (docs/PLAN.md section 3.3).</summary>
internal sealed class PublisherApiOptions
{
    public const string SectionName = "PublisherApi";

    public int HttpPort { get; set; } = 5080;

    /// <summary>
    /// false (default): loopback only (127.0.0.1 and ::1). true: every interface, for remote clients;
    /// the installer's optional firewall rule only makes sense together with this flag.
    /// </summary>
    public bool ListenAnyAddress { get; set; }

    /// <summary>Time given to in-flight requests (each waiting for a broker confirm) on service stop.</summary>
    public int ShutdownTimeoutSeconds { get; set; } = 30;
}

internal sealed class PublisherApiOptionsValidator : IValidateOptions<PublisherApiOptions>
{
    public const int MaxShutdownTimeoutSeconds = 300;

    public ValidateOptionsResult Validate(string? name, PublisherApiOptions options)
    {
        var failures = new List<string>();
        if (!PortValidator.IsInRange(options.HttpPort))
        {
            failures.Add($"PublisherApi:HttpPort is {options.HttpPort}; it must be between {PortValidator.MinPort} and {PortValidator.MaxPort}.");
        }

        if (options.ShutdownTimeoutSeconds is < 1 or > MaxShutdownTimeoutSeconds)
        {
            failures.Add($"PublisherApi:ShutdownTimeoutSeconds is {options.ShutdownTimeoutSeconds}; it must be between 1 and {MaxShutdownTimeoutSeconds}.");
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }
}

/// <summary>
/// Kestrel endpoints from the <c>PublisherApi</c> section. Read from raw configuration, without
/// validation: WebApplicationBuilder.Build() already resolves the Kestrel options, before
/// ValidateOnStart runs and before logging is usable, so a validated IOptions here would turn a bad
/// port into an unlogged crash. An invalid value adds no endpoint here and is reported, logged,
/// by ValidateOnStart at host start. Endpoints set in code take precedence over "urls" /
/// ASPNETCORE_URLS (https://learn.microsoft.com/aspnet/core/fundamentals/servers/kestrel/endpoints).
/// </summary>
internal sealed class KestrelEndpointSetup(IConfiguration configuration) : IConfigureOptions<KestrelServerOptions>
{
    public void Configure(KestrelServerOptions options)
    {
        var section = configuration.GetSection(PublisherApiOptions.SectionName);
        var rawPort = section[nameof(PublisherApiOptions.HttpPort)];
        var port = rawPort is null ? new PublisherApiOptions().HttpPort : PortValidator.TryParse(rawPort.Trim(), out var parsed) ? parsed : 0;
        var listenAny = bool.TryParse(section[nameof(PublisherApiOptions.ListenAnyAddress)], out var any) && any;

        if (PortValidator.IsInRange(port))
        {
            if (listenAny)
            {
                options.ListenAnyIP(port);
            }
            else
            {
                options.ListenLocalhost(port);
            }
        }

        // No request body of this API comes anywhere near this; the default (30 MB) is pointless.
        options.Limits.MaxRequestBodySize = 64 * 1024;
        options.AddServerHeader = false;
    }
}
