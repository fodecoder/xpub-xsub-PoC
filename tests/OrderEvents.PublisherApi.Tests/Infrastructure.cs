using System.Collections.Concurrent;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.PublisherApi.Tests;

public sealed record PublishCall(IOrderEvent Event, string? CorrelationId);

/// <summary>Records every publish; <see cref="Behavior"/> decides the outcome (default: confirmed at attempt 1).</summary>
public sealed class FakeEventPublisher : IEventPublisher
{
    public ConcurrentQueue<PublishCall> Calls { get; } = new();

    public Func<IOrderEvent, string, PublishedEvent>? Behavior { get; set; }

    public Task<PublishedEvent> PublishAsync(IOrderEvent orderEvent, string? correlationId, CancellationToken cancellationToken)
    {
        Calls.Enqueue(new PublishCall(orderEvent, correlationId));
        var correlation = correlationId ?? "generated-by-fake";
        var result = Behavior is { } behavior
            ? behavior(orderEvent, correlation)
            : new PublishedEvent("msg-" + Calls.Count, correlation, EventTypes.For(orderEvent.GetType()), 1);
        return Task.FromResult(result);
    }
}

public sealed class FakeBrokerHealth : IBrokerHealth
{
    public BrokerHealthResult Result { get; set; } = new(true, "Connected; exchange present.");

    public Task<BrokerHealthResult> CheckAsync(CancellationToken cancellationToken = default) => Task.FromResult(Result);
}

/// <summary>
/// The real Program with the broker replaced by fakes. Production environment, as on an installed
/// machine (WebApplicationFactory defaults to Development). The connection warm-up is removed: it
/// would try to reach RabbitMQ and stop the host when no credential file exists.
/// </summary>
public sealed class PublisherApiFactory : WebApplicationFactory<Program>
{
    public static readonly DateTimeOffset Now = new(2026, 11, 26, 10, 30, 0, TimeSpan.Zero);

    private readonly Dictionary<string, string?> _settings;

    static PublisherApiFactory()
    {
        // Keeps log files and config lookups away from %ProgramData%\OrderEvents.
        TestRoot = Path.Combine(Path.GetTempPath(), "oe-pubapi-tests-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(TestRoot);
        Environment.SetEnvironmentVariable(Deployment.RootEnvironmentVariable, TestRoot);
    }

    public PublisherApiFactory(params (string Key, string Value)[] settings)
    {
        _settings = settings.ToDictionary(s => s.Key, s => (string?)s.Value, StringComparer.OrdinalIgnoreCase);
        // The fake publisher replaces the broker: skip the background connection attempt.
        _settings["Publisher:WarmUpConnection"] = "false";
    }

    public static string TestRoot { get; }

    public FakeEventPublisher Publisher { get; } = new();

    public FakeBrokerHealth Health { get; } = new();

    public FakeTimeProvider Time { get; } = new(Now);

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment(Environments.Production);
        builder.ConfigureAppConfiguration(configuration => configuration.AddInMemoryCollection(_settings));
        builder.ConfigureTestServices(services =>
        {
            services.RemoveAll<IEventPublisher>();
            services.AddSingleton<IEventPublisher>(Publisher);
            services.RemoveAll<IBrokerHealth>();
            services.AddSingleton<IBrokerHealth>(Health);
            services.RemoveAll<TimeProvider>();
            services.AddSingleton<TimeProvider>(Time);
        });
    }
}
