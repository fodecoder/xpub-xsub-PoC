using System.Diagnostics;
using System.Reflection;
using System.Security;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OrderEvents.Contracts;
using Serilog;
using Serilog.Events;
using Serilog.Formatting.Compact;

namespace OrderEvents.Messaging;

public static class OrderEventsHostingExtensions
{
    public const string EnvironmentVariablePrefix = "ORDEREVENTS_";

    /// <summary>
    /// Common setup of every OrderEvents service: configuration sources (docs/PLAN.md section 3.3),
    /// Serilog, Windows service integration, <see cref="RabbitMqOptions"/> with validation.
    /// Configuration order (later wins): the builder's own sources (appsettings.json in the content
    /// root, ...), %ROOT%\config\installer.ini, %ROOT%\config\override.json (reload on change),
    /// environment variables ORDEREVENTS_*, command line (<paramref name="args"/>; default: the process
    /// arguments). Pass the same args given to the builder.
    /// </summary>
    public static IHostApplicationBuilder AddOrderEventsDefaults(this IHostApplicationBuilder builder, string serviceName, string[]? args = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceName);

        AddConfigurationSources(builder.Configuration, args ?? Environment.GetCommandLineArgs().Skip(1).ToArray());

        var version = Assembly.GetEntryAssembly()?.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? typeof(OrderEventsHostingExtensions).Assembly.GetName().Version?.ToString()
            ?? "unknown";
        builder.Services.AddSingleton(new OrderEventsServiceInfo(serviceName, version));

        var eventLogAvailable = IsEventLogSourceRegistered(serviceName);
        builder.Services.AddSerilog(
            (services, logger) => ConfigureSerilog(logger, builder.Configuration, serviceName, eventLogAvailable),
            preserveStaticLogger: true);

        builder.Services.AddWindowsService(options => options.ServiceName = serviceName);
        builder.Services.AddRabbitMqCore(defaultUserName: null);
        builder.Services.AddHostedService(sp => new StartupBanner(
            sp.GetRequiredService<OrderEventsServiceInfo>(),
            sp.GetRequiredService<IOptions<RabbitMqOptions>>(),
            sp.GetRequiredService<IHostEnvironment>(),
            sp.GetRequiredService<ILogger<StartupBanner>>(),
            eventLogAvailable));
        return builder;
    }

    /// <summary>Publisher side: <see cref="IEventPublisher"/>, <see cref="IBrokerHealth"/> and a background
    /// connection warm-up. Default broker user: <see cref="Topology.PublisherUser"/>.</summary>
    public static IServiceCollection AddOrderEventsPublisher(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddRabbitMqCore(Topology.PublisherUser);
        services.AddOptions<PublisherOptions>().BindConfiguration(PublisherOptions.SectionName).ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<PublisherOptions>, PublisherOptionsValidator>());
        services.TryAddSingleton<ConfirmingPublisher>();
        services.TryAddSingleton<IEventPublisher>(sp => sp.GetRequiredService<ConfirmingPublisher>());
        services.AddHostedService<ConnectionWarmup>();
        return services;
    }

    /// <summary>
    /// Consumer side: a hosted service consuming <c>orderevents.&lt;consumerName&gt;</c> with
    /// <typeparamref name="THandler"/> (resolved per delivery from a new scope). Default broker user:
    /// <see cref="Topology.UserFor(string)"/>. Requires <see cref="AddOrderEventsDefaults"/>.
    /// </summary>
    public static IServiceCollection AddOrderEventsConsumer<THandler>(this IServiceCollection services, string consumerName)
        where THandler : class, IEventHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        _ = Topology.QueueFor(consumerName);
        services.AddRabbitMqCore(Topology.UserFor(consumerName));
        services.AddOptions<ConsumerOptions>().BindConfiguration(ConsumerOptions.SectionName).ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<ConsumerOptions>, ConsumerOptionsValidator>());
        services.TryAddScoped<THandler>();
        services.AddSingleton<IHostedService>(sp => new ConsumerHostedService(
            consumerName,
            typeof(THandler),
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<RabbitConnectionProvider>(),
            sp.GetRequiredService<IOptions<ConsumerOptions>>(),
            sp.GetService<OrderEventsServiceInfo>()
                ?? throw new InvalidOperationException("Call builder.AddOrderEventsDefaults(serviceName) before AddOrderEventsConsumer."),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<ConsumerHostedService>>()));
        return services;
    }

    internal static void AddConfigurationSources(IConfigurationBuilder configuration, string[] commandLineArgs)
    {
        var configDirectory = Deployment.ConfigDirectory;
        if (Directory.Exists(configDirectory))
        {
            // One provider rooted at the config folder; watching only happens where it exists, never
            // on a parent such as %ProgramData%.
            var files = new PhysicalFileProvider(configDirectory);
            configuration.AddIniFile(files, Deployment.InstallerConfigFile, optional: true, reloadOnChange: false);
            configuration.AddJsonFile(files, Deployment.OverrideConfigFile, optional: true, reloadOnChange: true);
        }

        configuration.AddEnvironmentVariables(EnvironmentVariablePrefix);
        configuration.AddCommandLine(commandLineArgs);
    }

    private static void AddRabbitMqCore(this IServiceCollection services, string? defaultUserName)
    {
        services.TryAddSingleton(TimeProvider.System);
        if (defaultUserName is not null)
        {
            services.PostConfigure<RabbitMqOptions>(o =>
            {
                if (string.IsNullOrWhiteSpace(o.UserName))
                {
                    o.UserName = defaultUserName;
                }
            });
        }

        if (services.Any(d => d.ServiceType == typeof(RabbitConnectionProvider)))
        {
            return;
        }

        services.AddOptions<RabbitMqOptions>().BindConfiguration(RabbitMqOptions.SectionName).ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<RabbitMqOptions>, RabbitMqOptionsValidator>());
        services.AddSingleton<RabbitConnectionProvider>();
        services.TryAddSingleton<IBrokerHealth, BrokerHealth>();
    }

    private static void ConfigureSerilog(LoggerConfiguration logger, IConfiguration configuration, string serviceName, bool eventLogAvailable)
    {
        var retainedDays = configuration.GetValue("LogFiles:RetainedDays", 30);
        var fileSizeLimit = configuration.GetValue<long>("LogFiles:FileSizeLimitBytes", 100L * 1024 * 1024);

        logger
            .MinimumLevel.Information()
            .MinimumLevel.Override("Microsoft", LogEventLevel.Warning)
            .MinimumLevel.Override("Microsoft.Hosting.Lifetime", LogEventLevel.Information)
            // After the defaults so the "Serilog" section (e.g. override.json) can change levels
            // without recompiling.
            .ReadFrom.Configuration(configuration)
            .Enrich.FromLogContext()
            .Enrich.WithProperty("Service", serviceName)
            .WriteTo.Console(formatProvider: System.Globalization.CultureInfo.InvariantCulture)
            .WriteTo.File(
                new CompactJsonFormatter(),
                Path.Combine(Deployment.LogDirectory(serviceName), serviceName + "-.clef"),
                rollingInterval: RollingInterval.Day,
                retainedFileCountLimit: retainedDays,
                fileSizeLimitBytes: fileSizeLimit,
                rollOnFileSizeLimit: true,
                shared: false);

        if (eventLogAvailable && OperatingSystem.IsWindows())
        {
            // manageEventSource: false — creating a source needs admin rights; the installer does it.
            logger.WriteTo.EventLog(
                source: serviceName,
                logName: "Application",
                manageEventSource: false,
                restrictedToMinimumLevel: LogEventLevel.Warning,
                formatProvider: System.Globalization.CultureInfo.InvariantCulture);
        }
    }

    /// <summary>
    /// The EventLog sink does not create the source when manageEventSource is false, but
    /// EventLog.WriteEntry on an unregistered source tries to register it, which fails without admin
    /// rights on every Warning. So the sink is only added when the source exists.
    /// </summary>
    private static bool IsEventLogSourceRegistered(string serviceName)
    {
        if (!OperatingSystem.IsWindows())
        {
            return false;
        }

        try
        {
            return EventLog.SourceExists(serviceName);
        }
        catch (SecurityException)
        {
            // SourceExists scans every log, including Security, which non-admin accounts cannot
            // read when the source is not found in the readable ones.
            return false;
        }
        catch (InvalidOperationException)
        {
            return false;
        }
    }
}

internal sealed class StartupBanner(
    OrderEventsServiceInfo serviceInfo,
    IOptions<RabbitMqOptions> rabbitOptions,
    IHostEnvironment environment,
    ILogger<StartupBanner> logger,
    bool eventLogAvailable) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var rabbit = rabbitOptions.Value;
        logger.LogInformation(
            "Starting {Service} {Version} ({Environment}); root {Root}; installer.ini present {InstallerConfigPresent}; override.json present {OverrideConfigPresent}",
            serviceInfo.ServiceName,
            serviceInfo.Version,
            environment.EnvironmentName,
            Deployment.Root,
            File.Exists(Path.Combine(Deployment.ConfigDirectory, Deployment.InstallerConfigFile)),
            File.Exists(Path.Combine(Deployment.ConfigDirectory, Deployment.OverrideConfigFile)));
        logger.LogInformation(
            "RabbitMQ {Host}:{AmqpPort} (management {ManagementPort}) vhost {VirtualHost} user {UserName}; password source {PasswordSource}",
            rabbit.Host,
            rabbit.AmqpPort,
            rabbit.ManagementPort,
            rabbit.VirtualHost,
            rabbit.UserName,
            string.IsNullOrEmpty(rabbit.Password) ? "credential file" : "configuration (development only)");
        if (!eventLogAvailable)
        {
            logger.LogWarning("Event Log source {Service} is not registered (installer not run?): Event Log sink disabled", serviceInfo.ServiceName);
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

/// <summary>Opens the publisher connection in the background so the first request does not pay for
/// it and connection problems show up in the log at startup, without blocking host start.</summary>
internal sealed class ConnectionWarmup(
    RabbitConnectionProvider connections, IOptions<PublisherOptions> options, ILogger<ConnectionWarmup> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!options.Value.WarmUpConnection)
        {
            logger.LogInformation("Publisher connection warm-up disabled (Publisher:WarmUpConnection=false); connecting on first publish");
            return;
        }

        try
        {
            await connections.GetConnectionAsync(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogDebug("Connection warm-up cancelled by shutdown");
        }
    }
}
