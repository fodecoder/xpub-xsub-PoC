using Microsoft.Extensions.Hosting;
using OrderEvents.Consumer.Audit;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

if (AuditReport.IsRequested(args))
{
    return await AuditReport.RunAsync(args, Console.Out, Console.Error, CancellationToken.None).ConfigureAwait(false);
}

// Explicit content root: as a Windows service the working directory is %WINDIR%\System32, and
// appsettings.json lives next to the (single-file) executable.
var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory,
});
builder.AddOrderEventsDefaults(ServiceNames.Audit, args);
builder.Services.AddOrderEventsConsumer<AuditHandler>(ConsumerNames.Audit);

using var host = builder.Build();
await host.RunAsync().ConfigureAwait(false);
return 0;
