using OrderEvents.Contracts;
using Serilog;
using Serilog.Events;
using Serilog.Formatting.Compact;

namespace OrderEvents.Provisioning.Logging;

/// <summary>
/// Writes console output for the installer and support, and compact JSON logs under
/// <see cref="Deployment.LogDirectory"/> for the provisioning service.
/// </summary>
internal static class ToolLogging
{
    public static ILogger Create(bool verbose, out string? logFile)
    {
        var configuration = new LoggerConfiguration()
            .MinimumLevel.Is(verbose ? LogEventLevel.Debug : LogEventLevel.Information)
            .Enrich.WithProperty("Service", ServiceNames.Provisioning)
            .WriteTo.Console(
                outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}",
                standardErrorFromLevel: LogEventLevel.Error,
                formatProvider: System.Globalization.CultureInfo.InvariantCulture);

        logFile = TryPrepareLogDirectory(out var directory)
            ? Path.Combine(directory, "provisioning-.json")
            : null;

        if (logFile is not null)
        {
            configuration = configuration.WriteTo.File(
                new CompactJsonFormatter(),
                logFile,
                rollingInterval: RollingInterval.Day,
                retainedFileCountLimit: 31,
                // The tool is short lived: flush on every event so nothing is lost if the
                // installer kills the process after a timeout.
                buffered: false,
                shared: true);
        }

        return configuration.CreateLogger();
    }

    private static bool TryPrepareLogDirectory(out string directory)
    {
        directory = Deployment.LogDirectory(ServiceNames.Provisioning);
        try
        {
            Directory.CreateDirectory(directory);
            var probe = Path.Combine(directory, ".write-probe");
            File.WriteAllText(probe, string.Empty);
            File.Delete(probe);
            return true;
        }
        catch (Exception ex) when (ex is UnauthorizedAccessException or IOException)
        {
            // Not elevated and %ProgramData%\OrderEvents\logs is protected: console only.
            return false;
        }
    }
}
