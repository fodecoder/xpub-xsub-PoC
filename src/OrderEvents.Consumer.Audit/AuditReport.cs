using System.Globalization;
using Microsoft.Data.Sqlite;
using OrderEvents.Contracts;
using OrderEvents.Messaging;

namespace OrderEvents.Consumer.Audit;

/// <summary>
/// <c>--report</c>: read-only summary of the audit database for demos and support (e.g. after a crash
/// test, compare the total with the number of published orders). It never builds the host, so it
/// needs neither broker credentials nor a running broker, and it does not write logs or data.
/// </summary>
internal static class AuditReport
{
    public const string Switch = "--report";
    public const int DefaultLast = 20;
    public const int MaxLast = 10_000;

    public const int ExitOk = 0;
    public const int ExitError = 1;
    public const int ExitInvalidArguments = 2;
    public const int ExitDatabaseNotFound = 3;

    public const string Usage =
        """
        Usage: OrderEvents.Consumer.Audit.exe --report [--since <ISO 8601 date/time>] [--last <N>] [--database <path>]
          --since     only events received at or after this instant (no offset = UTC), e.g. 2026-11-26T10:00:00Z
          --last      number of most recent message ids to print (default 20)
          --database  audit database to read (default: %ORDEREVENTS_ROOT%\data\OrderEvents.Audit\audit.db)
        Read-only; does not start the consumer and does not contact the broker.
        """;

    public static bool IsRequested(IEnumerable<string> args) =>
        args.Any(a => string.Equals(a, Switch, StringComparison.OrdinalIgnoreCase));

    public static string DefaultDatabasePath => SqliteConsumerStore.PathFor(ServiceNames.Audit, ConsumerNames.Audit);

    public static async Task<int> RunAsync(IReadOnlyList<string> args, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(args);
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

        if (!TryParse(args, out var options, out var problem))
        {
            await error.WriteLineAsync(problem).ConfigureAwait(false);
            await error.WriteLineAsync(Usage).ConfigureAwait(false);
            return ExitInvalidArguments;
        }

        if (options.ShowHelp)
        {
            await output.WriteLineAsync(Usage).ConfigureAwait(false);
            return ExitOk;
        }

        if (!File.Exists(options.DatabasePath))
        {
            await error.WriteLineAsync("Audit database not found: " + options.DatabasePath +
                " (the service has not started yet, or ORDEREVENTS_ROOT points elsewhere).").ConfigureAwait(false);
            return ExitDatabaseNotFound;
        }

        try
        {
            await WriteReportAsync(options, output, cancellationToken).ConfigureAwait(false);
            return ExitOk;
        }
        catch (SqliteException ex)
        {
            await error.WriteLineAsync("Cannot read audit database " + options.DatabasePath + ": " + ex.Message).ConfigureAwait(false);
            return ExitError;
        }
    }

    internal static bool TryParse(IReadOnlyList<string> args, out ReportOptions options, out string problem)
    {
        options = new ReportOptions(DefaultDatabasePath, null, DefaultLast, false);
        problem = string.Empty;
        for (var i = 0; i < args.Count; i++)
        {
            var (name, inlineValue) = Split(args[i]);
            switch (name.ToLowerInvariant())
            {
                case Switch:
                    break;
                case "--help" or "-h" or "-?":
                    options = options with { ShowHelp = true };
                    break;
                case "--since":
                    if (!TryValue(args, ref i, inlineValue, out var since)
                        || !DateTimeOffset.TryParse(since, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
                    {
                        problem = "--since needs an ISO 8601 date/time, e.g. 2026-11-26T10:00:00Z.";
                        return false;
                    }

                    options = options with { Since = parsed };
                    break;
                case "--last":
                    if (!TryValue(args, ref i, inlineValue, out var last)
                        || !int.TryParse(last, NumberStyles.None, CultureInfo.InvariantCulture, out var count)
                        || count < 0 || count > MaxLast)
                    {
                        problem = "--last needs an integer between 0 and " + MaxLast.ToString(CultureInfo.InvariantCulture) + ".";
                        return false;
                    }

                    options = options with { Last = count };
                    break;
                case "--database":
                    if (!TryValue(args, ref i, inlineValue, out var path) || string.IsNullOrWhiteSpace(path))
                    {
                        problem = "--database needs a file path.";
                        return false;
                    }

                    options = options with { DatabasePath = Path.GetFullPath(path) };
                    break;
                default:
                    problem = "Unknown argument for --report: " + args[i];
                    return false;
            }
        }

        return true;
    }

    private static async Task WriteReportAsync(ReportOptions options, TextWriter output, CancellationToken cancellationToken)
    {
        var connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = options.DatabasePath,
            Mode = SqliteOpenMode.ReadOnly,

            // A support tool must not keep the file open after it exits.
            Pooling = false,
        }.ToString();

        var connection = new SqliteConnection(connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            object since = options.Since is { } value ? AuditHandler.FormatTimestamp(value) : DBNull.Value;

            await output.WriteLineAsync("Audit database: " + options.DatabasePath).ConfigureAwait(false);
            await output.WriteLineAsync("Since: " + (options.Since is { } s ? AuditHandler.FormatTimestamp(s) : "(all)")).ConfigureAwait(false);

            long total;
            long orders;
            long redelivered;
            using (var totals = connection.CreateCommand())
            {
                totals.CommandText =
                    "SELECT COUNT(*), COUNT(DISTINCT order_id), COALESCE(SUM(delivery_count > 0), 0) FROM audit_events " +
                    "WHERE $since IS NULL OR received_at >= $since;";
                totals.Parameters.AddWithValue("$since", since);
                var reader = await totals.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
                    total = reader.GetInt64(0);
                    orders = reader.GetInt64(1);
                    redelivered = reader.GetInt64(2);
                }
            }

            await output.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"Total events: {total} (distinct orders: {orders}, redelivered: {redelivered})")).ConfigureAwait(false);

            await output.WriteLineAsync("Events per type:").ConfigureAwait(false);
            using (var perType = connection.CreateCommand())
            {
                perType.CommandText =
                    "SELECT event_type, COUNT(*) FROM audit_events WHERE $since IS NULL OR received_at >= $since " +
                    "GROUP BY event_type ORDER BY event_type;";
                perType.Parameters.AddWithValue("$since", since);
                var reader = await perType.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        await output.WriteLineAsync(string.Create(
                            CultureInfo.InvariantCulture,
                            $"  {reader.GetString(0),-40} {reader.GetInt64(1),8}")).ConfigureAwait(false);
                    }
                }
            }

            if (options.Last == 0)
            {
                return;
            }

            await output.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"Last {options.Last} events (newest first): received_at | message_id | event_type | order_id | delivery_count")).ConfigureAwait(false);
            using (var lastEvents = connection.CreateCommand())
            {
                // rowid = insertion (commit) order, also when two events share the same received_at.
                lastEvents.CommandText =
                    "SELECT received_at, message_id, event_type, order_id, delivery_count FROM audit_events " +
                    "WHERE $since IS NULL OR received_at >= $since ORDER BY rowid DESC LIMIT $last;";
                lastEvents.Parameters.AddWithValue("$since", since);
                lastEvents.Parameters.AddWithValue("$last", options.Last);
                var reader = await lastEvents.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        await output.WriteLineAsync(string.Create(
                            CultureInfo.InvariantCulture,
                            $"  {reader.GetString(0)} | {reader.GetString(1)} | {reader.GetString(2)} | {reader.GetString(3)} | {reader.GetInt64(4)}")).ConfigureAwait(false);
                    }
                }
            }
        }
    }

    private static (string Name, string? InlineValue) Split(string arg)
    {
        var equals = arg.IndexOf('=', StringComparison.Ordinal);
        return arg.StartsWith("--", StringComparison.Ordinal) && equals > 0
            ? (arg[..equals], arg[(equals + 1)..])
            : (arg, null);
    }

    private static bool TryValue(IReadOnlyList<string> args, ref int index, string? inlineValue, out string value)
    {
        if (inlineValue is not null)
        {
            value = inlineValue;
            return true;
        }

        if (index + 1 < args.Count && !args[index + 1].StartsWith("--", StringComparison.Ordinal))
        {
            value = args[++index];
            return true;
        }

        value = string.Empty;
        return false;
    }
}

internal sealed record ReportOptions(string DatabasePath, DateTimeOffset? Since, int Last, bool ShowHelp);
