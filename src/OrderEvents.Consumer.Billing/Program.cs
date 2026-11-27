using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using OrderEvents.Consumer.Billing;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

// A Windows service starts in %WINDIR%\System32: the content root (appsettings.json) must be the
// executable's folder, not the current directory.
var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory,
});

builder.AddOrderEventsDefaults(ServiceNames.Billing, args);

builder.Services.AddOptions<BillingOptions>()
    .BindConfiguration(BillingOptions.SectionName)
    .Validate(o => o.SimulateCrashOnOrderAmount is null or > 0m, "Billing:SimulateCrashOnOrderAmount must be empty or greater than zero.")
    .ValidateOnStart();
builder.Services.TryAddSingleton<IProcessTerminator, FailFastProcessTerminator>();
builder.Services.AddHostedService<BillingStartupCheck>();
builder.Services.AddOrderEventsConsumer<BillingHandler>(ConsumerNames.Billing);

using var host = builder.Build();
await host.RunAsync().ConfigureAwait(false);
