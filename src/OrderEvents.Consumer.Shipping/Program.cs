using OrderEvents.Consumer.Shipping;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

// The executable folder, not the working directory: "dotnet run" keeps the caller's directory and
// appsettings.json must be found the same way in console demos and as a service.
var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory,
});
builder.AddOrderEventsDefaults(ServiceNames.Shipping, args);

builder.Services
    .AddOptions<ShippingOptions>()
    .BindConfiguration(ShippingOptions.SectionName)
    .Validate(o => o.SimulateTransientFailures >= 0, "Shipping:SimulateTransientFailures must be >= 0.")
    .ValidateOnStart();
builder.Services.AddSingleton<TransientFailureSimulator>();
builder.Services.AddOrderEventsConsumer<ShippingHandler>(ConsumerNames.Shipping);

using var host = builder.Build();
await host.RunAsync().ConfigureAwait(false);
