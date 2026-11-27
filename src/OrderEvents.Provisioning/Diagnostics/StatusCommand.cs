using OrderEvents.Contracts;
using OrderEvents.Provisioning.Management;
using OrderEvents.Provisioning.Model;
using OrderEvents.Provisioning.Provision;
using OrderEvents.Provisioning.Security;
using Serilog;

namespace OrderEvents.Provisioning.Diagnostics;

internal sealed record StatusSettings(string Host, int ManagementPort, AdminOptions Admin);

/// <summary>Read-only diagnostics for support. Exit 0 = healthy, 7 = reachable but degraded.</summary>
internal sealed class StatusCommand(IManagementClientFactory factory, ISecretStore secrets, Func<string, string?> environment, TextWriter output, ILogger log)
{
    public async Task<int> RunAsync(StatusSettings s, CancellationToken ct)
    {
        var admin = new AdminCredentials(factory, secrets, new RandomPasswordGenerator(), environment, log);
        var (client, credential) = await admin.ResolveAsync(s.Admin, bootstrap: false, [], ct).ConfigureAwait(false);
        var problems = new List<string>();

        var overview = await client.GetOverviewAsync(ct).ConfigureAwait(false);
        output.WriteLine($"Broker:        RabbitMQ {overview.RabbitMqVersion} (Erlang {overview.ErlangVersion}) node {overview.Node}");
        output.WriteLine($"Management:    {factory.BaseAddress} as '{credential.UserName}'");

        var alarms = await client.GetAlarmsAsync(ct).ConfigureAwait(false);
        output.WriteLine($"Alarms:        {alarms ?? "none"}");
        if (alarms is not null)
        {
            problems.Add("resource alarm active (memory or disk): publishers are blocked");
        }

        if (!await client.VhostExistsAsync(Topology.VirtualHost, ct).ConfigureAwait(false))
        {
            output.WriteLine($"Virtual host:  {Topology.VirtualHost} MISSING (run provision)");
            log.Warning("Status: virtual host {VirtualHost} missing", Topology.VirtualHost);
            return ExitCodes.BrokerApiError;
        }

        output.WriteLine($"Virtual host:  {Topology.VirtualHost} OK");
        var exchanges = await client.GetExchangesAsync(Topology.VirtualHost, ct).ConfigureAwait(false);
        foreach (var exchange in TopologyDefinition.Exchanges)
        {
            var found = exchanges.Any(e => e.Name == exchange.Name && e.Type == exchange.Type);
            output.WriteLine($"Exchange:      {exchange.Name} ({exchange.Type}) {(found ? "OK" : "MISSING")}");
            if (!found)
            {
                problems.Add($"exchange {exchange.Name} missing");
            }
        }

        var queues = await client.GetQueuesAsync(Topology.VirtualHost, ct).ConfigureAwait(false);
        var bindings = await client.GetBindingsAsync(Topology.VirtualHost, ct).ConfigureAwait(false);
        var consumers = queues.Select(q => TopologyDefinition.TryGetConsumerFromQueue(q.Name, out var c) ? c : null).OfType<string>().Order(StringComparer.Ordinal).ToList();

        output.WriteLine();
        output.WriteLine($"{"Consumer",-12} {"Ready",8} {"Unacked",8} {"Cons",5} {"Bound",6} {"DLQ msgs",9}  Notes");
        foreach (var consumer in consumers)
        {
            var q = queues.First(x => x.Name == Topology.QueueFor(consumer));
            var dlq = queues.FirstOrDefault(x => x.Name == Topology.DeadLetterQueueFor(consumer));
            var bound = bindings.Any(b => b.Source == Topology.Exchange && b.Destination == q.Name);
            var notes = new List<string>();
            if (q.Consumers == 0)
            {
                notes.Add("no consumer connected (service stopped?)");
            }

            if (!bound)
            {
                notes.Add("NOT BOUND: receives no events");
                problems.Add($"queue {q.Name} not bound");
            }

            if (dlq is null)
            {
                notes.Add("DLQ MISSING");
                problems.Add($"DLQ of {consumer} missing");
            }
            else if (dlq.Messages > 0)
            {
                notes.Add("messages in DLQ: see runbook");
            }

            output.WriteLine($"{consumer,-12} {q.MessagesReady,8} {q.MessagesUnacknowledged,8} {q.Consumers,5} {(bound ? "yes" : "NO"),6} {dlq?.Messages.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-",9}  {string.Join("; ", notes)}");
            log.Information(
                "Status of {Queue}: {Ready} ready, {Unacked} unacked, {Consumers} consumers, bound {Bound}, DLQ {DeadLetters}",
                q.Name, q.MessagesReady, q.MessagesUnacknowledged, q.Consumers, bound, dlq?.Messages);
        }

        if (consumers.Count == 0)
        {
            output.WriteLine("(no consumer queues provisioned)");
        }

        output.WriteLine();
        output.WriteLine(problems.Count == 0 ? "Overall: OK" : "Overall: DEGRADED - " + string.Join("; ", problems));
        return problems.Count == 0 ? ExitCodes.Ok : ExitCodes.BrokerApiError;
    }
}
