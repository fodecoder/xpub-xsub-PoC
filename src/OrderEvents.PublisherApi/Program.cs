using Microsoft.Extensions.Hosting.WindowsServices;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using OrderEvents.PublisherApi;

var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,

    // Under the Service Control Manager the working directory is System32, and AddWindowsService
    // cannot move the content root of an already created WebApplicationBuilder: set it here so
    // appsettings.json is found next to the exe.
    // https://learn.microsoft.com/aspnet/core/host-and-deploy/windows-service?view=aspnetcore-10.0
    ContentRootPath = WindowsServiceHelpers.IsWindowsService() ? AppContext.BaseDirectory : default,
});

builder.AddOrderEventsDefaults(ServiceNames.PublisherApi, args);
builder.Services.AddOrderEventsPublisher();
builder.Services.AddPublisherApi();

var app = builder.Build();
app.UsePublisherApi();
return await app.RunPublisherApiAsync().ConfigureAwait(false);
