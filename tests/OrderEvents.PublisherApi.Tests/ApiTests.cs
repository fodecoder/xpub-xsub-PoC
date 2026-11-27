using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using OrderEvents.Contracts;
using OrderEvents.Messaging;
using Xunit;

namespace OrderEvents.PublisherApi.Tests;

public class CreateOrderTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Valid_order_returns_202_with_location_ids_and_echoed_correlation()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();
        var orderId = Guid.CreateVersion7();
        using var request = new HttpRequestMessage(HttpMethod.Post, "/orders")
        {
            Content = JsonContent.Create(new { customerId = "C-1", amount = 10.50m, currency = "EUR", orderId }),
        };
        request.Headers.Add("X-Correlation-Id", "client-corr-1");

        using var response = await client.SendAsync(request, Ct);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Null(response.Headers.Location);
        Assert.Equal("client-corr-1", Assert.Single(response.Headers.GetValues("X-Correlation-Id")));
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal(orderId, body.RootElement.GetProperty("orderId").GetGuid());
        Assert.Equal("msg-1", body.RootElement.GetProperty("messageId").GetString());
        Assert.Equal("client-corr-1", body.RootElement.GetProperty("correlationId").GetString());

        var call = Assert.Single(factory.Publisher.Calls);
        Assert.Equal("client-corr-1", call.CorrelationId);
        var created = Assert.IsType<OrderCreated>(call.Event);
        Assert.Equal(new OrderCreated(orderId, "C-1", 10.50m, "EUR", PublisherApiFactory.Now), created);
    }

    [Fact]
    public async Task Missing_order_id_gets_a_new_version_7_guid()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.PostAsJsonAsync("/orders", new { customerId = "C-1", amount = 1m, currency = "USD" }, Ct);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var created = Assert.IsType<OrderCreated>(Assert.Single(factory.Publisher.Calls).Event);
        Assert.Equal(7, created.OrderId.Version);
        Assert.Null(response.Headers.Location);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("has space")]
    [InlineData("x")] // replaced below by a 129-character value
    public async Task Invalid_or_missing_correlation_header_is_replaced(string? header)
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, "/orders")
        {
            Content = JsonContent.Create(new { customerId = "C-1", amount = 1m, currency = "EUR" }),
        };
        if (header is not null)
        {
            request.Headers.TryAddWithoutValidation("X-Correlation-Id", header == "x" ? new string('x', 129) : header);
        }

        using var response = await client.SendAsync(request, Ct);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var echoed = Assert.Single(response.Headers.GetValues("X-Correlation-Id"));
        Assert.True(Guid.TryParse(echoed, out _), echoed);
        Assert.Equal(echoed, Assert.Single(factory.Publisher.Calls).CorrelationId);
    }

    [Theory]
    [InlineData("""{"amount":1,"currency":"EUR"}""", "customerId")]
    [InlineData("""{"customerId":"  ","amount":1,"currency":"EUR"}""", "customerId")]
    [InlineData("""{"customerId":"C-1","currency":"EUR"}""", "amount")]
    [InlineData("""{"customerId":"C-1","amount":0,"currency":"EUR"}""", "amount")]
    [InlineData("""{"customerId":"C-1","amount":-5,"currency":"EUR"}""", "amount")]
    [InlineData("""{"customerId":"C-1","amount":1000000.01,"currency":"EUR"}""", "amount")]
    [InlineData("""{"customerId":"C-1","amount":1}""", "currency")]
    [InlineData("""{"customerId":"C-1","amount":1,"currency":"eur"}""", "currency")]
    [InlineData("""{"customerId":"C-1","amount":1,"currency":"EURO"}""", "currency")]
    [InlineData("""{"customerId":"C-1","amount":1,"currency":"EUR","orderId":"00000000-0000-0000-0000-000000000000"}""", "orderId")]
    public async Task Invalid_body_returns_400_validation_problem(string json, string field)
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.PostAsync("/orders", new StringContent(json, Encoding.UTF8, "application/json"), Ct);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal(400, body.RootElement.GetProperty("status").GetInt32());
        Assert.True(body.RootElement.GetProperty("errors").TryGetProperty(field, out _), body.RootElement.ToString());
        Assert.Empty(factory.Publisher.Calls);
    }

    [Fact]
    public async Task Customer_id_longer_than_64_is_rejected_and_64_is_accepted()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var tooLong = await client.PostAsJsonAsync("/orders", new { customerId = new string('c', 65), amount = 1m, currency = "EUR" }, Ct);
        using var limit = await client.PostAsJsonAsync("/orders", new { customerId = new string('c', 64), amount = 1_000_000m, currency = "EUR" }, Ct);

        Assert.Equal(HttpStatusCode.BadRequest, tooLong.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, limit.StatusCode);
    }

    [Theory]
    [InlineData("{not json", "application/json", HttpStatusCode.BadRequest)]
    [InlineData("", "application/json", HttpStatusCode.BadRequest)]
    [InlineData("customerId=C-1", "text/plain", HttpStatusCode.UnsupportedMediaType)]
    public async Task Unbindable_body_returns_problem_details(string content, string mediaType, HttpStatusCode expected)
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.PostAsync("/orders", new StringContent(content, Encoding.UTF8, mediaType), Ct);

        Assert.Equal(expected, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Empty(factory.Publisher.Calls);
    }

    [Fact]
    public async Task Publish_failure_returns_503_problem_with_message_id_and_no_exception_details()
    {
        await using var factory = new PublisherApiFactory();
        factory.Publisher.Behavior = (_, _) => throw new PublishFailedException(
            "msg-failed", PublishFailureReason.RetriesExhausted, 3, new InvalidOperationException("secret broker detail"));
        using var client = factory.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, "/orders")
        {
            Content = JsonContent.Create(new { customerId = "C-1", amount = 1m, currency = "EUR" }),
        };
        request.Headers.Add("X-Correlation-Id", "corr-503");

        using var response = await client.SendAsync(request, Ct);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Equal(TimeSpan.FromSeconds(5), response.Headers.RetryAfter?.Delta);
        Assert.Equal("corr-503", Assert.Single(response.Headers.GetValues("X-Correlation-Id")));
        var text = await response.Content.ReadAsStringAsync(Ct);
        using var body = JsonDocument.Parse(text);
        Assert.Equal("msg-failed", body.RootElement.GetProperty("messageId").GetString());
        Assert.Equal("RetriesExhausted", body.RootElement.GetProperty("reason").GetString());
        Assert.Equal("corr-503", body.RootElement.GetProperty("correlationId").GetString());
        Assert.DoesNotContain("secret broker detail", text, StringComparison.Ordinal);
        Assert.DoesNotContain("PublishFailedException", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Unexpected_exception_returns_500_problem_without_stack_trace()
    {
        await using var factory = new PublisherApiFactory();
        factory.Publisher.Behavior = (_, _) => throw new InvalidOperationException("secret internal detail");
        using var client = factory.CreateClient();

        using var response = await client.PostAsJsonAsync("/orders", new { customerId = "C-1", amount = 1m, currency = "EUR" }, Ct);

        Assert.Equal(HttpStatusCode.InternalServerError, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.True(response.Headers.Contains("X-Correlation-Id"));
        var text = await response.Content.ReadAsStringAsync(Ct);
        Assert.DoesNotContain("secret internal detail", text, StringComparison.Ordinal);
        Assert.DoesNotContain("InvalidOperationException", text, StringComparison.Ordinal);
        Assert.DoesNotContain(" at ", text, StringComparison.Ordinal);
    }
}

public class CancelOrderTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Valid_cancel_returns_202_and_publishes_order_cancelled()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();
        var orderId = Guid.CreateVersion7();

        using var response = await client.PostAsJsonAsync($"/orders/{orderId}/cancel", new { reason = "customer request" }, Ct);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Null(response.Headers.Location);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal(orderId, body.RootElement.GetProperty("orderId").GetGuid());
        var cancelled = Assert.IsType<OrderCancelled>(Assert.Single(factory.Publisher.Calls).Event);
        Assert.Equal(new OrderCancelled(orderId, "customer request", PublisherApiFactory.Now), cancelled);
    }

    [Theory]
    [InlineData("{}")]
    [InlineData("""{"reason":" "}""")]
    public async Task Missing_reason_returns_400(string json)
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.PostAsync(
            $"/orders/{Guid.CreateVersion7()}/cancel", new StringContent(json, Encoding.UTF8, "application/json"), Ct);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.True(body.RootElement.GetProperty("errors").TryGetProperty("reason", out _));
        Assert.Empty(factory.Publisher.Calls);
    }

    [Fact]
    public async Task Reason_longer_than_256_and_empty_guid_are_rejected()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var tooLong = await client.PostAsJsonAsync($"/orders/{Guid.CreateVersion7()}/cancel", new { reason = new string('r', 257) }, Ct);
        using var emptyId = await client.PostAsJsonAsync($"/orders/{Guid.Empty}/cancel", new { reason = "x" }, Ct);

        Assert.Equal(HttpStatusCode.BadRequest, tooLong.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, emptyId.StatusCode);
        Assert.Empty(factory.Publisher.Calls);
    }

    [Fact]
    public async Task Non_guid_id_returns_404_problem()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.PostAsJsonAsync("/orders/not-a-guid/cancel", new { reason = "x" }, Ct);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
    }
}

public class HealthTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Healthy_broker_returns_200()
    {
        await using var factory = new PublisherApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.GetAsync("/health", Ct);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True(response.Headers.CacheControl?.NoStore);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal("Healthy", body.RootElement.GetProperty("status").GetString());
        Assert.Equal("Connected; exchange present.", body.RootElement.GetProperty("broker").GetString());
    }

    [Fact]
    public async Task Unhealthy_broker_returns_503()
    {
        await using var factory = new PublisherApiFactory();
        factory.Health.Result = new BrokerHealthResult(false, "Not connected to RabbitMQ.");
        using var client = factory.CreateClient();

        using var response = await client.GetAsync("/health", Ct);

        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync(Ct));
        Assert.Equal("Unhealthy", body.RootElement.GetProperty("status").GetString());
        Assert.Equal("Not connected to RabbitMQ.", body.RootElement.GetProperty("broker").GetString());
    }
}

public class ConfigurationTests
{
    [Fact]
    public async Task Shutdown_timeout_defaults_to_30_seconds_and_follows_configuration()
    {
        await using var defaults = new PublisherApiFactory();
        await using var custom = new PublisherApiFactory(("PublisherApi:ShutdownTimeoutSeconds", "12"));

        Assert.Equal(TimeSpan.FromSeconds(30), defaults.Services.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout);
        Assert.Equal(TimeSpan.FromSeconds(12), custom.Services.GetRequiredService<IOptions<HostOptions>>().Value.ShutdownTimeout);
    }

    [Fact]
    public async Task Defaults_are_localhost_on_port_5080()
    {
        await using var factory = new PublisherApiFactory();

        var options = factory.Services.GetRequiredService<IOptions<PublisherApiOptions>>().Value;

        Assert.Equal(5080, options.HttpPort);
        Assert.False(options.ListenAnyAddress);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("65536")]
    [InlineData("-1")]
    public async Task Out_of_range_port_fails_at_start(string port)
    {
        // WebApplicationFactory swallows start-up exceptions (it reports ObjectDisposedException),
        // so the registration is exercised on a minimal host with the same AddPublisherApi.
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = Environments.Production });
        builder.WebHost.UseTestServer();
        builder.Configuration["PublisherApi:HttpPort"] = port;
        builder.Services.AddPublisherApi();
        await using var app = builder.Build();

        var ex = await Assert.ThrowsAsync<OptionsValidationException>(() => app.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains(ex.Failures, f => f.Contains("PublisherApi:HttpPort", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(5080, true)]
    [InlineData(65535, true)]
    [InlineData(0, false)]
    [InlineData(65536, false)]
    public void Validator_checks_port_range(int port, bool valid)
    {
        var result = new PublisherApiOptionsValidator().Validate(null, new PublisherApiOptions { HttpPort = port });

        Assert.Equal(valid, result.Succeeded);
    }

    [Theory]
    [InlineData("abc-123", true)]
    [InlineData("a", true)]
    [InlineData("", false)]
    [InlineData("has space", false)]
    [InlineData("tab\t", false)]
    [InlineData("èè", false)]
    public void Correlation_id_must_be_visible_ascii(string value, bool valid) =>
        Assert.Equal(valid, Correlation.IsValid(value));

    [Fact]
    public void Correlation_id_length_limit_is_128()
    {
        Assert.True(Correlation.IsValid(new string('a', 128)));
        Assert.False(Correlation.IsValid(new string('a', 129)));
    }
}
