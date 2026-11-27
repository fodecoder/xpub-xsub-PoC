using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using OrderEvents.Provisioning.Model;

namespace OrderEvents.Provisioning.Management;

internal sealed class HttpManagementClientFactory : IManagementClientFactory, IDisposable
{
    private readonly HttpClient _http;

    public HttpManagementClientFactory(string host, int managementPort, TimeSpan requestTimeout)
    {
        BaseAddress = new UriBuilder(Uri.UriSchemeHttp, host, managementPort, "/api/").Uri;
        _http = new HttpClient(new SocketsHttpHandler
        {
            // Short connect timeout: "broker unreachable" must be reported quickly to the installer.
            ConnectTimeout = TimeSpan.FromSeconds(5),
            PooledConnectionLifetime = TimeSpan.FromMinutes(1),
        })
        {
            BaseAddress = BaseAddress,
            Timeout = requestTimeout,
        };
    }

    public Uri BaseAddress { get; }

    public IManagementClient Create(string userName, string password) => new HttpManagementClient(_http, userName, password);

    public async Task<bool> ProbeAsync(CancellationToken ct)
    {
        try
        {
            // The unauthenticated landing page is the only stable fingerprint: verified on 4.4.1 that
            // /api/overview answers 401 without a WWW-Authenticate realm, while "/" serves the UI
            // whose <title> is "RabbitMQ Management".
            using var response = await _http.GetAsync(new Uri("/", UriKind.Relative), ct).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode)
            {
                return false;
            }

            var body = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            return body.Contains("RabbitMQ Management", StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            return false;
        }
    }

    public void Dispose() => _http.Dispose();
}

/// <summary>Management HTTP API client. Basic authentication per request; no secret is ever logged.</summary>
internal sealed class HttpManagementClient : IManagementClient
{
    private readonly HttpClient _http;
    private readonly AuthenticationHeaderValue _auth;
    private readonly string _userName;

    public HttpManagementClient(HttpClient http, string userName, string password)
    {
        _http = http;
        _userName = userName;
        _auth = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.UTF8.GetBytes(userName + ":" + password)));
    }

    public async Task<OverviewInfo> GetOverviewAsync(CancellationToken ct)
    {
        using var doc = await GetJsonAsync("overview", ct).ConfigureAwait(false)
            ?? throw ApiError("GET /api/overview", HttpStatusCode.NotFound, "not found");
        var root = doc.RootElement;
        return new OverviewInfo(Str(root, "rabbitmq_version"), Str(root, "erlang_version"), Str(root, "node"), Str(root, "cluster_name"));
    }

    public async Task<WhoAmI> WhoAmIAsync(CancellationToken ct)
    {
        using var doc = await GetJsonAsync("whoami", ct).ConfigureAwait(false)
            ?? throw ApiError("GET /api/whoami", HttpStatusCode.NotFound, "not found");
        return new WhoAmI(Str(doc.RootElement, "name"), Tags(doc.RootElement));
    }

    public async Task<bool> VhostExistsAsync(string vhost, CancellationToken ct)
    {
        using var doc = await GetJsonAsync("vhosts/" + E(vhost), ct).ConfigureAwait(false);
        return doc is not null;
    }

    public Task PutVhostAsync(string vhost, string description, CancellationToken ct) =>
        SendAsync(HttpMethod.Put, "vhosts/" + E(vhost), new JsonObject
        {
            ["description"] = description,
            ["default_queue_type"] = "quorum",
        }, ct);

    public async Task<IReadOnlyList<ExchangeInfo>> GetExchangesAsync(string vhost, CancellationToken ct)
    {
        using var doc = await GetJsonAsync("exchanges/" + E(vhost), ct).ConfigureAwait(false);
        return doc is null
            ? []
            : doc.RootElement.EnumerateArray()
                .Select(e => new ExchangeInfo(Str(e, "name"), Str(e, "type"), Bool(e, "durable"), Bool(e, "auto_delete"), Bool(e, "internal")))
                .ToList();
    }

    public Task PutExchangeAsync(string vhost, ExchangeSpec exchange, CancellationToken ct) =>
        SendAsync(HttpMethod.Put, "exchanges/" + E(vhost) + "/" + E(exchange.Name), new JsonObject
        {
            ["type"] = exchange.Type,
            ["durable"] = exchange.Durable,
            ["auto_delete"] = exchange.AutoDelete,
            ["internal"] = exchange.Internal,
            ["arguments"] = new JsonObject(),
        }, ct);

    public async Task<IReadOnlyList<QueueInfo>> GetQueuesAsync(string vhost, CancellationToken ct)
    {
        using var doc = await GetJsonAsync("queues/" + E(vhost), ct).ConfigureAwait(false);
        if (doc is null)
        {
            return [];
        }

        var result = new List<QueueInfo>();
        foreach (var q in doc.RootElement.EnumerateArray())
        {
            var args = new Dictionary<string, string>(StringComparer.Ordinal);
            if (q.TryGetProperty("arguments", out var a) && a.ValueKind == JsonValueKind.Object)
            {
                foreach (var p in a.EnumerateObject())
                {
                    args[p.Name] = p.Value.ValueKind == JsonValueKind.String ? p.Value.GetString() ?? string.Empty : p.Value.GetRawText();
                }
            }

            result.Add(new QueueInfo(
                Str(q, "name"), Str(q, "type"), Bool(q, "durable"), Bool(q, "auto_delete"), args,
                Long(q, "messages"), Long(q, "messages_ready"), Long(q, "messages_unacknowledged"), (int)Long(q, "consumers")));
        }

        return result;
    }

    public Task PutQueueAsync(string vhost, QueueSpec queue, CancellationToken ct)
    {
        var args = new JsonObject();
        foreach (var (key, value) in queue.Arguments)
        {
            args[key] = value switch
            {
                null => null,
                string s => JsonValue.Create(s),
                int i => JsonValue.Create(i),
                long l => JsonValue.Create(l),
                bool b => JsonValue.Create(b),
                _ => JsonValue.Create(TopologyDefinition.Canonical(value)),
            };
        }

        return SendAsync(HttpMethod.Put, "queues/" + E(vhost) + "/" + E(queue.Name), new JsonObject
        {
            ["durable"] = true,
            ["auto_delete"] = false,
            ["arguments"] = args,
        }, ct);
    }

    public Task DeleteQueueAsync(string vhost, string queue, CancellationToken ct) =>
        SendAsync(HttpMethod.Delete, "queues/" + E(vhost) + "/" + E(queue), null, ct, notFoundIsOk: true);

    public async Task<IReadOnlyList<BindingInfo>> GetBindingsAsync(string vhost, CancellationToken ct)
    {
        using var doc = await GetJsonAsync("bindings/" + E(vhost), ct).ConfigureAwait(false);
        return doc is null
            ? []
            : doc.RootElement.EnumerateArray()
                .Select(b => new BindingInfo(Str(b, "source"), Str(b, "destination"), Str(b, "destination_type"), Str(b, "routing_key"), Str(b, "properties_key")))
                .ToList();
    }

    public Task CreateBindingAsync(string vhost, BindingSpec binding, CancellationToken ct) =>
        SendAsync(HttpMethod.Post, "bindings/" + E(vhost) + "/e/" + E(binding.Exchange) + "/q/" + E(binding.Queue), new JsonObject
        {
            ["routing_key"] = binding.RoutingKey,
            ["arguments"] = new JsonObject(),
        }, ct);

    public Task DeleteBindingAsync(string vhost, string exchange, string queue, string propertiesKey, CancellationToken ct) =>
        SendAsync(HttpMethod.Delete, "bindings/" + E(vhost) + "/e/" + E(exchange) + "/q/" + E(queue) + "/" + E(propertiesKey), null, ct, notFoundIsOk: true);

    public async Task<IReadOnlyList<UserInfo>> GetUsersAsync(CancellationToken ct)
    {
        using var doc = await GetJsonAsync("users", ct).ConfigureAwait(false);
        return doc is null
            ? []
            : doc.RootElement.EnumerateArray()
                .Select(u => new UserInfo(Str(u, "name"), Tags(u), Str(u, "password_hash"), Str(u, "hashing_algorithm")))
                .ToList();
    }

    public Task PutUserAsync(string user, string password, string tags, CancellationToken ct) =>
        SendAsync(HttpMethod.Put, "users/" + E(user), new JsonObject
        {
            ["password"] = password,
            ["tags"] = tags,
        }, ct);

    public Task DeleteUserAsync(string user, CancellationToken ct) =>
        SendAsync(HttpMethod.Delete, "users/" + E(user), null, ct, notFoundIsOk: true);

    public async Task<IReadOnlyList<PermissionInfo>> GetPermissionsAsync(string vhost, CancellationToken ct)
    {
        using var doc = await GetJsonAsync("vhosts/" + E(vhost) + "/permissions", ct).ConfigureAwait(false);
        return doc is null
            ? []
            : doc.RootElement.EnumerateArray()
                .Select(p => new PermissionInfo(Str(p, "user"), new Permission(Str(p, "configure"), Str(p, "write"), Str(p, "read"))))
                .ToList();
    }

    public Task PutPermissionsAsync(string vhost, string user, Permission permission, CancellationToken ct) =>
        SendAsync(HttpMethod.Put, "permissions/" + E(vhost) + "/" + E(user), new JsonObject
        {
            ["configure"] = permission.Configure,
            ["write"] = permission.Write,
            ["read"] = permission.Read,
        }, ct);

    public async Task<IReadOnlyList<NodeInfo>> GetNodesAsync(CancellationToken ct)
    {
        using var doc = await GetJsonAsync("nodes", ct).ConfigureAwait(false);
        return doc is null
            ? []
            : doc.RootElement.EnumerateArray()
                .Select(n => new NodeInfo(
                    Str(n, "name"),
                    n.TryGetProperty("config_files", out var cf) && cf.ValueKind == JsonValueKind.Array
                        ? cf.EnumerateArray().Select(x => x.GetString() ?? string.Empty).ToList()
                        : [],
                    NullableStr(n, "db_dir"),
                    NullableStr(n, "enabled_plugin_file"),
                    Bool(n, "running")))
                .ToList();
    }

    public async Task<IReadOnlyList<FeatureFlagInfo>> GetFeatureFlagsAsync(CancellationToken ct)
    {
        using var doc = await GetJsonAsync("feature-flags", ct).ConfigureAwait(false);
        return doc is null
            ? []
            : doc.RootElement.EnumerateArray()
                .Select(f => new FeatureFlagInfo(Str(f, "name"), Str(f, "state"), Str(f, "stability")))
                .ToList();
    }

    public async Task<string?> GetAlarmsAsync(CancellationToken ct)
    {
        using var response = await RawSendAsync(HttpMethod.Get, "health/checks/alarms", null, ct).ConfigureAwait(false);
        if (response.IsSuccessStatusCode)
        {
            return null;
        }

        if (response.StatusCode == HttpStatusCode.ServiceUnavailable)
        {
            var body = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
            return Truncate(body);
        }

        throw await ToErrorAsync(HttpMethod.Get, "health/checks/alarms", response, ct).ConfigureAwait(false);
    }

    public async Task<bool?> IsPortListenerAsync(int port, CancellationToken ct)
    {
        var path = "health/checks/port-listener/" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
        using var response = await RawSendAsync(HttpMethod.Get, path, null, ct).ConfigureAwait(false);
        return response.StatusCode switch
        {
            HttpStatusCode.OK => true,
            HttpStatusCode.ServiceUnavailable => false,
            _ => null,
        };
    }

    private async Task<JsonDocument?> GetJsonAsync(string path, CancellationToken ct)
    {
        using var response = await RawSendAsync(HttpMethod.Get, path, null, ct).ConfigureAwait(false);
        if (response.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
        }

        if (!response.IsSuccessStatusCode)
        {
            throw await ToErrorAsync(HttpMethod.Get, path, response, ct).ConfigureAwait(false);
        }

        var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        await using (stream.ConfigureAwait(false))
        {
            return await JsonDocument.ParseAsync(stream, cancellationToken: ct).ConfigureAwait(false);
        }
    }

    private async Task SendAsync(HttpMethod method, string path, JsonObject? body, CancellationToken ct, bool notFoundIsOk = false)
    {
        using var response = await RawSendAsync(method, path, body, ct).ConfigureAwait(false);
        if (response.IsSuccessStatusCode || (notFoundIsOk && response.StatusCode == HttpStatusCode.NotFound))
        {
            return;
        }

        throw await ToErrorAsync(method, path, response, ct).ConfigureAwait(false);
    }

    private async Task<HttpResponseMessage> RawSendAsync(HttpMethod method, string path, JsonObject? body, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(method, new Uri(path, UriKind.Relative));
        request.Headers.Authorization = _auth;
        if (body is not null)
        {
            request.Content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json");
        }

        HttpResponseMessage response;
        try
        {
            response = await _http.SendAsync(request, ct).ConfigureAwait(false);
        }
        catch (HttpRequestException ex)
        {
            throw Unreachable(ex);
        }
        catch (TaskCanceledException ex) when (!ct.IsCancellationRequested)
        {
            throw Unreachable(ex);
        }

        if (response.StatusCode == HttpStatusCode.Unauthorized)
        {
            response.Dispose();
            throw new ProvisioningException(
                ExitCodes.AuthenticationFailed,
                $"The broker rejected the credentials of user '{_userName}' (HTTP 401).",
                "Wrong password, the user does not exist, or the user has no management tag. The 'guest' user only works from localhost.",
                "Check the user in the RabbitMQ dashboard, or re-run provisioning with --admin-user and --admin-password-env.");
        }

        if (response.StatusCode == HttpStatusCode.Forbidden)
        {
            response.Dispose();
            throw new ProvisioningException(
                ExitCodes.AuthenticationFailed,
                $"User '{_userName}' is not allowed to perform {method} /api/{StripQuery(path)} (HTTP 403).",
                "The user lacks the 'administrator' tag or permissions on the virtual host.",
                "Use the orderevents-admin user or an administrator user (--admin-user / --admin-password-env).");
        }

        return response;
    }

    private ProvisioningException Unreachable(Exception ex) => new(
        ExitCodes.BrokerUnreachable,
        $"Cannot reach the RabbitMQ management API at {_http.BaseAddress}.",
        "The RabbitMQ service is stopped, the management plugin is not enabled, or the management port is different.",
        "Start the 'RabbitMQ' Windows service, run 'OrderEvents.Provisioning broker-configure', and check --management-port.",
        ex);

    private static async Task<ProvisioningException> ToErrorAsync(HttpMethod method, string path, HttpResponseMessage response, CancellationToken ct)
    {
        string body;
        try
        {
            body = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        }
        catch (HttpRequestException)
        {
            body = string.Empty;
        }

        return ApiError(method + " /api/" + StripQuery(path), response.StatusCode, Truncate(body));
    }

    private static ProvisioningException ApiError(string operation, HttpStatusCode status, string reason) => new(
        ExitCodes.BrokerApiError,
        $"The RabbitMQ management API returned {(int)status} for {operation}: {reason}",
        "The broker refused the change (for example an existing object with different settings) or is not healthy.",
        "Read the reason above and the RabbitMQ log (%APPDATA%\\RabbitMQ\\log or RABBITMQ_BASE\\log); fix the object in the dashboard if it was created manually.");

    private static string StripQuery(string path) => path.Split('?')[0];

    private static string Truncate(string text) => text.Length <= 500 ? text : text[..500] + "...";

    private static string E(string segment) => Uri.EscapeDataString(segment);

    private static string Str(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() ?? string.Empty : string.Empty;

    private static string? NullableStr(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static bool Bool(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.True;

    private static long Long(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out var n) ? n : 0;

    /// <summary>RabbitMQ 3.x returns tags as a comma separated string, 4.x as an array.</summary>
    private static List<string> Tags(JsonElement e)
    {
        if (!e.TryGetProperty("tags", out var t))
        {
            return [];
        }

        return t.ValueKind switch
        {
            JsonValueKind.Array => t.EnumerateArray().Select(x => x.GetString() ?? string.Empty).Where(x => x.Length > 0).ToList(),
            JsonValueKind.String => (t.GetString() ?? string.Empty).Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).ToList(),
            _ => [],
        };
    }
}
