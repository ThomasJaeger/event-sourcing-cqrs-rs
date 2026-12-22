using System.Globalization;
using System.Text.Json;
using EventSourcingCqrs.Infrastructure.EventStore.Postgres;
using EventSourcingCqrs.Infrastructure.ReadModels.Postgres;
using EventSourcingCqrs.Projections.Infrastructure;
using Npgsql;
using NpgsqlTypes;

// Replays the worker-status specification (specs/workers/status.scenarios.json) through the reads
// C#'s `Workers --status` makes on the PostgreSQL provider: the dispatch and schedule readers and the
// checkpoint store's progress, combined by WorkerHealthReader under the policy the setting names.
// Only the observation is fixed, at the scenario's time, so the ages are the scenario's to state. The
// report is serialized with the options Program.cs prints it with and compared member by member in
// the order written, and the exit code is the one Program.cs maps the report to.
internal sealed class StatusReplay(Func<Task<NpgsqlDataSource>> database)
{
    private const string Report = "worker-status";

    // The rows a scenario lists, with every column it leaves out filled with a value no rule reads.
    // The Rust runner seeds with the same statements.
    private const string Clear = """
        TRUNCATE event_store.outbox, event_store.outbox_quarantine, event_store.delayed_commands,
                 event_store.delayed_commands_quarantine, read_models.projection_checkpoints
        """;

    // An event can record a business fact far older than its append (migration 0032), so every
    // row's event occurred decades before the row was enqueued. A reader that aged the head from the
    // event would misreport every scenario that has a head.
    private const string InsertOutbox = """
        INSERT INTO event_store.outbox
            (event_id, event_type, payload, metadata, occurred_utc, global_position, enqueued_utc,
             sent_utc, attempt_count, next_attempt_at)
        VALUES (gen_random_uuid(), 'OrderPlaced', '{}', '{}', '2001-01-01T00:00:00Z', $2, $1::timestamptz,
                $3::timestamptz, $4, $5::timestamptz)
        """;

    private const string InsertOutboxQuarantine = """
        INSERT INTO event_store.outbox_quarantine
            (outbox_id, event_id, event_type, payload, metadata, occurred_utc, attempt_count, final_error)
        SELECT n, gen_random_uuid(), 'OrderPlaced', '{}', '{}', '2026-03-14T09:00:00Z', 5, 'status scenario'
        FROM generate_series(1, $1) AS n
        """;

    private const string InsertDelayedCommand = """
        INSERT INTO event_store.delayed_commands
            (fire_at_utc, command_type, command_payload, correlation_id, causation_id, actor_id,
             service_name, idempotency_key, scheduled_by_stream_id, scheduled_by_step,
             dispatched_at_utc, cancelled_at_utc)
        VALUES ($1::timestamptz, 'CancelOrder', '{}', gen_random_uuid(), gen_random_uuid(),
                gen_random_uuid(), 'status-scenario', gen_random_uuid()::text, 'status-scenario',
                'status-scenario', $2::timestamptz, $3::timestamptz)
        """;

    private const string InsertDelayedCommandQuarantine = """
        INSERT INTO event_store.delayed_commands_quarantine
            (delayed_command_id, fire_at_utc, command_type, command_payload, correlation_id,
             causation_id, actor_id, service_name, idempotency_key, scheduled_by_stream_id,
             scheduled_by_step, attempt_count, final_error)
        SELECT n, '2026-03-14T09:00:00Z', 'CancelOrder', '{}', gen_random_uuid(), gen_random_uuid(),
               gen_random_uuid(), 'status-scenario', gen_random_uuid()::text, 'status-scenario',
               'status-scenario', 5, 'status scenario'
        FROM generate_series(1, $1) AS n
        """;

    private const string InsertCheckpoint = """
        INSERT INTO read_models.projection_checkpoints (projection_name, position, last_success_utc)
        VALUES ($1, $2, $3::timestamptz)
        """;

    public async Task<Verdict> ReplayAsync(string file, string report, JsonElement defaults, JsonElement scenario)
    {
        var name = scenario.GetProperty("name").GetString()!;
        var then = scenario.GetProperty("then");
        var expectedExit = then.GetProperty("exit_code").GetInt32();
        var expectedReport = then.GetProperty("report");
        var expected = $"exit {expectedExit}, {WireJson.Show(expectedReport)}";
        Verdict Unexplained(string actual, string reason)
            => new(file, name, Classification.Unexplained, expected, actual, reason);

        if (report != Report)
            return Unexplained($"C# prints no report named {report}", "the file names a report C# does not print");

        var given = scenario.GetProperty("given");
        var source = await database();
        await SeedAsync(source, given);

        WorkerHealthPolicy policy;
        try
        {
            policy = WorkerHealthPolicy.FromSeconds(
                given.TryGetProperty("alert_after_seconds", out var setting) ? setting.GetString() : null);
        }
        catch (Exception exception)
        {
            return Unexplained($"{exception.GetType().Name}: {exception.Message}", "C# refuses the setting");
        }

        var observed = DateTimeOffset.Parse(
            defaults.GetProperty("observed_utc").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        var reader = new WorkerHealthReader(
            new PostgresDispatchHealthReader(new NpgsqlConnectionFactory(source)),
            new PostgresScheduleHealthReader(new NpgsqlConnectionFactory(source)),
            new PostgresCheckpointStore(new NpgsqlReadModelConnectionFactory(source)),
            policy,
            new FixedClock(observed));
        var status = await reader.ReadAsync(CancellationToken.None);

        // What src/Hosts/Workers/Program.cs prints and returns once the read succeeds.
        var printed = JsonSerializer.Serialize(status, JsonSerializerOptions.Web);
        var exit = status.NeedsAttention ? 2 : status.Dispatch.Incomplete ? 3 : 0;

        using var actual = JsonDocument.Parse(printed);
        var mismatches = new List<string>();
        if (exit != expectedExit)
            mismatches.Add($"C# exits {exit} where the specification expects {expectedExit}");
        var difference = WireJson.Difference(expectedReport, actual.RootElement, "$")
            ?? OrderDifference(expectedReport, actual.RootElement, "$");
        if (difference is not null)
            mismatches.Add(difference);
        return mismatches.Count == 0
            ? new Verdict(file, name, Classification.Matched)
            : Unexplained($"exit {exit}, {printed}", string.Join("\n             ", mismatches));
    }

    private static async Task SeedAsync(NpgsqlDataSource database, JsonElement given)
    {
        await ExecuteAsync(database, Clear);
        foreach (var row in Rows(given, "outbox"))
        {
            await ExecuteAsync(database, InsertOutbox,
                Text(row, "enqueued_utc"), Number(row, "global_position", NpgsqlDbType.Bigint),
                Text(row, "sent_utc"), Number(row, "attempt_count", NpgsqlDbType.Integer),
                Text(row, "next_attempt_at"));
        }
        if (given.TryGetProperty("outbox_quarantine", out var outboxQuarantined))
            await ExecuteAsync(database, InsertOutboxQuarantine, Count(outboxQuarantined));
        foreach (var row in Rows(given, "delayed_commands"))
        {
            await ExecuteAsync(database, InsertDelayedCommand,
                Text(row, "fire_at_utc"), Text(row, "dispatched_at_utc"), Text(row, "cancelled_at_utc"));
        }
        if (given.TryGetProperty("delayed_commands_quarantine", out var commandsQuarantined))
            await ExecuteAsync(database, InsertDelayedCommandQuarantine, Count(commandsQuarantined));
        foreach (var row in Rows(given, "checkpoints"))
        {
            await ExecuteAsync(database, InsertCheckpoint,
                Text(row, "projection_name"), Number(row, "position", NpgsqlDbType.Bigint),
                Text(row, "last_success_utc"));
        }
    }

    private static IEnumerable<JsonElement> Rows(JsonElement given, string table)
        => given.TryGetProperty(table, out var rows) ? rows.EnumerateArray() : [];

    // Every member a row names is required, so a misspelled column fails the run instead of seeding
    // a null. A timestamp goes as text and PostgreSQL parses it, so no client conversion touches it.
    private static NpgsqlParameter Text(JsonElement row, string column)
    {
        var value = row.GetProperty(column);
        return new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            Value = value.ValueKind == JsonValueKind.Null ? DBNull.Value : value.GetString()!,
        };
    }

    private static NpgsqlParameter Number(JsonElement row, string column, NpgsqlDbType type)
        => new() { NpgsqlDbType = type, Value = row.GetProperty(column).GetInt64() };

    private static NpgsqlParameter Count(JsonElement count)
        => new() { NpgsqlDbType = NpgsqlDbType.Integer, Value = count.GetInt32() };

    private static async Task ExecuteAsync(NpgsqlDataSource database, string sql, params NpgsqlParameter[] parameters)
    {
        await using var command = database.CreateCommand(sql);
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync();
    }

    // WireJson compares members by name. A report is read by people as well as programs, so the
    // order System.Text.Json writes the members in is part of what the specification states.
    private static string? OrderDifference(JsonElement expected, JsonElement actual, string path)
    {
        switch (expected.ValueKind)
        {
            case JsonValueKind.Object:
                var expectedNames = expected.EnumerateObject().Select(member => member.Name).ToList();
                var actualNames = actual.EnumerateObject().Select(member => member.Name).ToList();
                if (!expectedNames.SequenceEqual(actualNames, StringComparer.Ordinal))
                    return $"{path}: C# writes the members in the order {string.Join(", ", actualNames)}";
                foreach (var member in expected.EnumerateObject())
                {
                    var difference = OrderDifference(member.Value, actual.GetProperty(member.Name), $"{path}.{member.Name}");
                    if (difference is not null)
                        return difference;
                }
                return null;
            case JsonValueKind.Array:
                var index = 0;
                foreach (var (left, right) in expected.EnumerateArray().Zip(actual.EnumerateArray()))
                {
                    var difference = OrderDifference(left, right, $"{path}[{index++}]");
                    if (difference is not null)
                        return difference;
                }
                return null;
            default:
                return null;
        }
    }

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
