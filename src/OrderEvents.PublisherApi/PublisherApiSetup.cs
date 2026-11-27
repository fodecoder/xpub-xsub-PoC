using System.Globalization;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace OrderEvents.PublisherApi;

internal static class PublisherApiSetup
{
    public const int ExitCodeInvalidConfiguration = 2;
    public const int ExitCodeUnexpected = 1;

    private const string LoggerCategory = "OrderEvents.PublisherApi";

    public static IServiceCollection AddPublisherApi(this IServiceCollection services)
    {
        services.AddOptions<PublisherApiOptions>().BindConfiguration(PublisherApiOptions.SectionName).ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<PublisherApiOptions>, PublisherApiOptionsValidator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<KestrelServerOptions>, KestrelEndpointSetup>());

        // HostOptions is read when the host is built, before ValidateOnStart runs, so it must not
        // depend on the validated IOptions<PublisherApiOptions> (an invalid value would throw before
        // logging exists). An out-of-range value keeps the default here and fails validation at start.
        // The "HostOptions" section is not bound by the host; HostOptions is configured from
        // "shutdownTimeoutSeconds" only, so it is set explicitly.
        services.AddOptions<HostOptions>().Configure<IConfiguration>((host, configuration) =>
        {
            var raw = configuration[PublisherApiOptions.SectionName + ":" + nameof(PublisherApiOptions.ShutdownTimeoutSeconds)];
            var seconds = raw is null ? new PublisherApiOptions().ShutdownTimeoutSeconds : ParseSeconds(raw);
            if (seconds is >= 1 and <= PublisherApiOptionsValidator.MaxShutdownTimeoutSeconds)
            {
                host.ShutdownTimeout = TimeSpan.FromSeconds(seconds);
            }
        });

        services.AddProblemDetails(options => options.CustomizeProblemDetails = context =>
        {
            if (Correlation.Find(context.HttpContext) is { } correlationId)
            {
                context.ProblemDetails.Extensions["correlationId"] = correlationId;
            }
        });

        // Binding failures (malformed JSON, wrong content type) become a plain 400/415 that
        // UseStatusCodePages turns into problem details. With ThrowOnBadRequest (the Development
        // default) they would reach the exception handler, which in ASP.NET Core 10 answers 500.
        // https://learn.microsoft.com/aspnet/core/fundamentals/error-handling-api?view=aspnetcore-10.0
        services.Configure<RouteHandlerOptions>(options => options.ThrowOnBadRequest = false);
        return services;
    }

    public static WebApplication UsePublisherApi(this WebApplication app)
    {
        // Outermost so that the correlation header and the request log line cover error responses.
        app.UseMiddleware<CorrelationMiddleware>();

        // With AddProblemDetails both write RFC 9457 bodies; the exception handler never includes
        // exception details. It is inside the developer exception page that WebApplication adds in
        // Development, so it handles the exception first and stack traces are never returned.
        app.UseExceptionHandler();
        app.UseStatusCodePages();

        app.MapOrderEndpoints();
        app.MapHealthEndpoint();
        return app;
    }

    /// <summary>Runs until shutdown; logs fatal start-up and run-time failures before the process exits.</summary>
    public static async Task<int> RunPublisherApiAsync(this WebApplication app)
    {
        var logger = app.Services.GetRequiredService<ILoggerFactory>().CreateLogger(LoggerCategory);
        var exitCode = 0;
        app.Lifetime.ApplicationStarted.Register(() =>
        {
            var api = app.Services.GetRequiredService<IOptions<PublisherApiOptions>>().Value;
            logger.LogInformation(
                "Publisher API listening on {Addresses} (ListenAnyAddress {ListenAnyAddress})",
                string.Join(", ", app.Urls), api.ListenAnyAddress);
        });

        try
        {
            await app.RunAsync().ConfigureAwait(false);
        }
        catch (OptionsValidationException ex)
        {
            logger.LogCritical(ex, "Invalid configuration, the service cannot start: {Failures}", string.Join(" ", ex.Failures));
            exitCode = ExitCodeInvalidConfiguration;
        }
        catch (Exception ex)
        {
            // E.g. the HTTP port is already in use (Kestrel bind failure) or several options are invalid.
            logger.LogCritical(ex, "Publisher API terminated unexpectedly");
            exitCode = ExitCodeUnexpected;
        }
        finally
        {
            // Disposing the host flushes the Serilog sinks.
            await app.DisposeAsync().ConfigureAwait(false);
        }

        // Non-zero exit code lets the Service Control Manager apply the recovery actions.
        Environment.ExitCode = exitCode;
        return exitCode;
    }

    private static int ParseSeconds(string raw) =>
        int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var seconds) ? seconds : -1;
}
