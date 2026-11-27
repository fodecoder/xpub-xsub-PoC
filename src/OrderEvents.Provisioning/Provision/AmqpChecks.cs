using OrderEvents.Messaging.Security;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace OrderEvents.Provisioning.Provision;

internal enum CredentialCheck
{
    Valid,
    Rejected,
    NotVerifiable,
}

/// <summary>Authoritative counts reported by the queue itself (AMQP queue.declare-ok).</summary>
internal sealed record QueueCounts(uint Messages, uint Consumers);

/// <summary>
/// Checks that need the AMQP port instead of the management API:
/// - credential check: RabbitMQ 4.4.1 does not return password hashes over HTTP (verified
///   2026-11-26: GET /api/users reports only "has_password"), and application users have no
///   management tag, so an AMQP login is the only reliable test;
/// - queue counts: management message counts are statistics refreshed every few seconds
///   (observed 0 for a queue holding messages), so they must never decide a deletion.
/// </summary>
internal interface IAmqpChecks
{
    Task<CredentialCheck> CheckCredentialAsync(string user, string password, CancellationToken ct);

    /// <summary>Null when the queue does not exist. Throws <see cref="ProvisioningException"/> (exit 4) if AMQP is unreachable.</summary>
    Task<QueueCounts?> InspectQueueAsync(BrokerCredential admin, string queue, CancellationToken ct);
}

internal sealed class AmqpChecks(string host, int amqpPort, string virtualHost) : IAmqpChecks
{
    public async Task<CredentialCheck> CheckCredentialAsync(string user, string password, CancellationToken ct)
    {
        try
        {
            var connection = await Factory(user, password, "credential check").CreateConnectionAsync(ct).ConfigureAwait(false);
            await using (connection.ConfigureAwait(false))
            {
                await connection.CloseAsync(ct).ConfigureAwait(false);
            }

            return CredentialCheck.Valid;
        }
        catch (BrokerUnreachableException ex) when (ex.InnerException is AuthenticationFailureException)
        {
            return CredentialCheck.Rejected;
        }
        catch (BrokerUnreachableException)
        {
            // Port closed, or vhost access not yet granted (first run): never rotate on a guess.
            return CredentialCheck.NotVerifiable;
        }
    }

    public async Task<QueueCounts?> InspectQueueAsync(BrokerCredential admin, string queue, CancellationToken ct)
    {
        IConnection connection;
        try
        {
            connection = await Factory(admin.UserName, admin.Password, "queue check").CreateConnectionAsync(ct).ConfigureAwait(false);
        }
        catch (BrokerUnreachableException ex)
        {
            throw new ProvisioningException(
                ExitCodes.BrokerUnreachable,
                $"Cannot connect to AMQP {host}:{amqpPort} to verify that queue '{queue}' is empty; nothing was deleted.",
                "The AMQP port is wrong or blocked, or orderevents-admin has no access to the virtual host.",
                "Check --amqp-port and the broker listeners, then re-run.",
                ex);
        }

        await using (connection.ConfigureAwait(false))
        {
            var channel = await connection.CreateChannelAsync(cancellationToken: ct).ConfigureAwait(false);
            await using (channel.ConfigureAwait(false))
            {
                try
                {
                    var ok = await channel.QueueDeclarePassiveAsync(queue, ct).ConfigureAwait(false);
                    return new QueueCounts(ok.MessageCount, ok.ConsumerCount);
                }
                catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.NotFound)
                {
                    return null;
                }
            }
        }
    }

    private ConnectionFactory Factory(string user, string password, string purpose) => new()
    {
        HostName = host,
        Port = amqpPort,
        VirtualHost = virtualHost,
        UserName = user,
        Password = password,
        ClientProvidedName = "OrderEvents.Provisioning " + purpose,
        RequestedConnectionTimeout = TimeSpan.FromSeconds(10),
        AutomaticRecoveryEnabled = false,
    };
}
