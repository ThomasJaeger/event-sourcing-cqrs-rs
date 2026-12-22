using System.Buffers.Text;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using EventSourcingCqrs.Infrastructure.EventStore.Postgres;
using EventSourcingCqrs.Infrastructure.Migrations.Postgres;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using Testcontainers.PostgreSql;

namespace CSharpApiReplay;

// Sends every exchange in specs/api/exchanges.json to the C# Api and compares what comes back:
// the status, the Content-Type, and the body member by member, numbers by their text. A "csharp"
// entry in the file says where C# answers differently on purpose; such an exchange counts as
// explained when C# answers what the entry says, and as unexplained when it does not, so a stale
// entry fails the run as surely as a wrong expectation does. The events a scenario stores are
// read back from event_store.events and compared the same way. With --sqlserver, --kurrent or
// --dynamodb the Api runs on that provider, with the read models still in PostgreSQL, and the file must
// hold there too, an entry of that store's own, such as "csharp_sqlserver", taking the place of a
// "csharp" one.
internal static class ApiReplay
{
    private const string Image = "postgres:16.6-alpine";
    private const string JsonContentType = "application/json; charset=utf-8";

    // C#'s DateTime in UTC as System.Text.Json writes it: seconds, then up to seven fractional
    // digits with the trailing zeros dropped, then Z.
    private static readonly Regex Timestamp =
        new(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{0,6}[1-9])?Z$", RegexOptions.CultureInvariant);

    public static async Task<int> Main(string[] args)
    {
        var paths = args.Where(arg => !arg.StartsWith("--", StringComparison.Ordinal)).ToArray();
        Func<Task<IEventLog>>? start = args.Except(paths).ToArray() switch
        {
            [] => null,
            ["--sqlserver"] => async () => await SqlServerLog.StartAsync(),
            ["--kurrent"] => async () => await KurrentLog.StartAsync(),
            ["--dynamodb"] => async () => await DynamoDbLog.StartAsync(),
            var other => throw new ArgumentException($"Unknown options: {string.Join(' ', other)}"),
        };
        var specPath = Path.GetFullPath(
            paths.Length > 0 ? paths[0] : Path.Combine("..", "..", "specs", "api", "exchanges.json"));
        // WebApplicationFactory finds the Api's content root through the manifest the build writes
        // next to this tool, and looks for it in the working directory.
        Directory.SetCurrentDirectory(AppContext.BaseDirectory);
        using var spec = JsonDocument.Parse(await File.ReadAllTextAsync(specPath));
        var secret = spec.RootElement.GetProperty("defaults").GetProperty("signing_secret").GetString()!;

        // The cluster's default collation is ICU's en-US, the one the Rust replay's cluster has
        // (postgres-testing), so a query that leaves its order to the collation is checked under
        // one that does not sort by byte.
        await using var container = new PostgreSqlBuilder(Image)
            .WithEnvironment("POSTGRES_INITDB_ARGS", "--locale-provider=icu --icu-locale=en-US")
            .Build();
        await container.StartAsync();
        var server = container.GetConnectionString();
        await using var log = start is null ? null : await start();

        var verdicts = new List<Verdict>();
        var index = 0;
        foreach (var scenario in spec.RootElement.GetProperty("scenarios").EnumerateArray())
        {
            index++;
            verdicts.AddRange(await ReplayAsync(scenario, $"exchange_{index}", server, log, secret));
        }
        return Report(verdicts);
    }

    private static async Task<List<Verdict>> ReplayAsync(
        JsonElement scenario, string database, string server, IEventLog? log, string secret)
    {
        var name = scenario.GetProperty("name").GetString()!;
        var connectionString = await CreateDatabaseAsync(server, database);
        if (log is not null)
            await log.EmptyAsync();
        IReadOnlyCollection<string> impossible = [];
        if (scenario.TryGetProperty("given", out var given))
        {
            await SeedAsync(connectionString, given, log);
            if (log is not null && given.TryGetProperty("events", out var events))
                impossible = await log.SeedAsync(events);
        }

        await using var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(builder =>
        {
            builder.UseEnvironment("Production");
            foreach (var (setting, value) in log?.Settings ?? InPostgres(connectionString))
                builder.UseSetting(setting, value);
            builder.UseSetting("READ_MODEL_CONNECTION_STRING", connectionString);
            builder.UseSetting("FORWARDED_IDENTITY_SIGNING_SECRET", secret);
            builder.ConfigureLogging(logging => logging.ClearProviders());
        });
        using var client = factory.CreateClient();

        var verdicts = new List<Verdict>();
        var step = 0;
        foreach (var exchange in scenario.GetProperty("exchanges").EnumerateArray())
        {
            step++;
            var label = $"{name} [{step}]";
            if (Names(exchange.GetProperty("request"), impossible))
            {
                verdicts.Add(new Verdict(label, Classification.Impossible));
                continue;
            }
            using var request = Request(exchange.GetProperty("request"), secret);
            using var response = await client.SendAsync(request);
            var answer = new Answer(
                (int)response.StatusCode,
                response.Content.Headers.ContentType?.ToString(),
                await response.Content.ReadAsStringAsync());
            verdicts.Add(Judge(label, exchange, "response", answer.Describe(), expected => Mismatch(expected, answer),
                csharpKey: log is not null && exchange.TryGetProperty(log.EntryKey, out _) ? log.EntryKey : "csharp"));
        }

        if (scenario.TryGetProperty("events", out _) && impossible.Count > 0)
        {
            verdicts.Add(new Verdict($"{name} [events]", Classification.Impossible));
        }
        else if (scenario.TryGetProperty("events", out _))
        {
            var stored = log is null
                ? await StoredEventsAsync(connectionString)
                : await log.StoredEventsAsync();
            verdicts.Add(Judge($"{name} [events]", scenario, "events", Describe(stored),
                expected => EventsMismatch(expected, stored), csharpKey: "csharp_events"));
        }
        return verdicts;
    }

    private static IReadOnlyDictionary<string, string> InPostgres(string connectionString)
        => new Dictionary<string, string>
        {
            ["EVENT_STORE_PROVIDER"] = "Postgres",
            ["EVENT_STORE_CONNECTION_STRING"] = connectionString,
        };

    // Whether a request's body names the aggregate of a stream the log could not be made to hold.
    private static bool Names(JsonElement request, IReadOnlyCollection<string> streams)
    {
        if (!request.TryGetProperty("body", out var body))
            return false;
        var text = body.GetRawText().Replace("-", "", StringComparison.Ordinal);
        return streams.Any(stream => text.Contains(stream[(stream.LastIndexOf(':') + 1)..], StringComparison.Ordinal));
    }

    // Matched when the file's expectation holds; explained when C# answers what the file's "csharp"
    // entry says it answers instead; unexplained otherwise.
    private static Verdict Judge(
        string label, JsonElement holder, string key, string actual,
        Func<JsonElement, string?> mismatchWith, string csharpKey = "csharp")
    {
        if (holder.TryGetProperty(csharpKey, out var csharp))
        {
            var reason = csharp.GetProperty("reason").GetString()!;
            var expected = csharp.GetProperty(key == "events" ? "events" : "response");
            var mismatch = mismatchWith(expected);
            return mismatch is null
                ? new Verdict(label, Classification.Explained, Reason: reason)
                : new Verdict(label, Classification.Unexplained, actual, $"the \"{csharpKey}\" entry does not hold: {mismatch}");
        }
        var miss = mismatchWith(holder.GetProperty(key));
        return miss is null
            ? new Verdict(label, Classification.Matched)
            : new Verdict(label, Classification.Unexplained, actual, miss);
    }

    private static HttpRequestMessage Request(JsonElement request, string secret)
    {
        var message = new HttpRequestMessage(
            new HttpMethod(request.GetProperty("method").GetString()!),
            request.GetProperty("path").GetString());
        if (request.TryGetProperty("identity", out var identity))
        {
            var value = identity.GetString()!;
            message.Headers.TryAddWithoutValidation("X-Forwarded-Identity", value);
            if (!request.TryGetProperty("signature", out var signature))
                message.Headers.TryAddWithoutValidation("X-Forwarded-Identity-Signature", Sign(secret, value));
            else if (signature.ValueKind == JsonValueKind.String)
                message.Headers.TryAddWithoutValidation("X-Forwarded-Identity-Signature", signature.GetString());
        }
        if (request.TryGetProperty("headers", out var headers))
        {
            foreach (var header in headers.EnumerateObject())
                message.Headers.TryAddWithoutValidation(header.Name, header.Value.GetString());
        }
        var text = request.TryGetProperty("body", out var body) ? body.GetRawText()
            : request.TryGetProperty("body_text", out var bodyText) ? bodyText.GetString()
            : null;
        if (text is not null)
        {
            var content = new ByteArrayContent(Encoding.UTF8.GetBytes(text));
            var contentType = request.TryGetProperty("content_type", out var declared)
                ? declared.ValueKind == JsonValueKind.Null ? null : declared.GetString()
                : JsonContentType;
            if (contentType is not null)
                content.Headers.TryAddWithoutValidation("Content-Type", contentType);
            message.Content = content;
        }
        return message;
    }

    private static string Sign(string secret, string value)
        => Base64Url.EncodeToString(
            HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes(value)));

    private static string? Mismatch(JsonElement expected, Answer answer)
    {
        var status = expected.GetProperty("status").GetInt32();
        if (answer.Status != status)
            return $"status {answer.Status}, expected {status}";
        if (!expected.TryGetProperty("body", out var body))
        {
            if (answer.Body.Length != 0)
                return "a body, expected none";
            return answer.ContentType is null ? null : $"Content-Type {answer.ContentType} with no body";
        }
        if (body.ValueKind == JsonValueKind.String && body.GetString() == "$any")
            return null;
        if (answer.ContentType != JsonContentType)
            return $"Content-Type {answer.ContentType ?? "(none)"}, expected {JsonContentType}";
        JsonDocument actual;
        try
        {
            actual = JsonDocument.Parse(answer.Body);
        }
        catch (JsonException)
        {
            return "a body that is not JSON";
        }
        using (actual)
            return JsonMismatch(body, actual.RootElement, "$");
    }

    // Members in the same order, numbers by their text: the wire form, not only the values.
    private static string? JsonMismatch(JsonElement expected, JsonElement actual, string path)
    {
        if (expected.ValueKind == JsonValueKind.String)
        {
            switch (expected.GetString())
            {
                case "$any":
                    return null;
                case "$timestamp":
                    return actual.ValueKind == JsonValueKind.String && Timestamp.IsMatch(actual.GetString()!)
                        ? null
                        : $"{path} is {actual.GetRawText()}, expected a UTC timestamp";
            }
        }
        if (expected.ValueKind != actual.ValueKind)
            return $"{path} is {actual.GetRawText()}, expected {expected.GetRawText()}";
        switch (expected.ValueKind)
        {
            case JsonValueKind.Object:
                var expectedMembers = expected.EnumerateObject().ToList();
                var actualMembers = actual.EnumerateObject().ToList();
                var expectedNames = string.Join(",", expectedMembers.Select(member => member.Name));
                var actualNames = string.Join(",", actualMembers.Select(member => member.Name));
                if (expectedNames != actualNames)
                    return $"{path} has members [{actualNames}], expected [{expectedNames}]";
                for (var i = 0; i < expectedMembers.Count; i++)
                {
                    var mismatch = JsonMismatch(expectedMembers[i].Value, actualMembers[i].Value, $"{path}.{expectedMembers[i].Name}");
                    if (mismatch is not null)
                        return mismatch;
                }
                return null;
            case JsonValueKind.Array:
                var expectedItems = expected.EnumerateArray().ToList();
                var actualItems = actual.EnumerateArray().ToList();
                if (expectedItems.Count != actualItems.Count)
                    return $"{path} has {actualItems.Count} items, expected {expectedItems.Count}";
                for (var i = 0; i < expectedItems.Count; i++)
                {
                    var mismatch = JsonMismatch(expectedItems[i], actualItems[i], $"{path}[{i}]");
                    if (mismatch is not null)
                        return mismatch;
                }
                return null;
            case JsonValueKind.Number:
                return expected.GetRawText() == actual.GetRawText()
                    ? null
                    : $"{path} is {actual.GetRawText()}, expected {expected.GetRawText()}";
            case JsonValueKind.String:
                return expected.GetString() == actual.GetString()
                    ? null
                    : $"{path} is {actual.GetRawText()}, expected {expected.GetRawText()}";
            default:
                return null;
        }
    }

    private static async Task<string> CreateDatabaseAsync(string server, string database)
    {
        await using (var connection = new NpgsqlConnection(server))
        {
            await connection.OpenAsync();
            await using var create = new NpgsqlCommand($"CREATE DATABASE {database}", connection);
            await create.ExecuteNonQueryAsync();
        }
        var connectionString = new NpgsqlConnectionStringBuilder(server) { Database = database }.ConnectionString;
        await new MigrationRunner(EventStorePostgresMigrations.Assembly, EventStorePostgresMigrations.ResourcePrefix)
            .RunPendingAsync(new MigrationRunnerOptions { ConnectionString = connectionString }, CancellationToken.None);
        return connectionString;
    }

    // The rows a scenario starts from, written straight into the read models and the event log the
    // Api reads, the way the C# ApiFixture seeds its administrator.
    private static async Task SeedAsync(string connectionString, JsonElement given, IEventLog? log)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        if (given.TryGetProperty("roles", out var roles))
        {
            foreach (var assignment in roles.EnumerateArray())
            {
                await using var insert = new NpgsqlCommand(
                    "INSERT INTO read_models.current_user_roles (user_id, role) VALUES ($1, $2)", connection);
                insert.Parameters.AddWithValue(Guid.Parse(assignment[0].GetString()!));
                insert.Parameters.AddWithValue(assignment[1].GetString()!);
                await insert.ExecuteNonQueryAsync();
            }
        }
        if (given.TryGetProperty("order_list", out var rows))
        {
            foreach (var row in rows.EnumerateArray())
            {
                await using var insert = new NpgsqlCommand(
                    "INSERT INTO read_models.order_list (order_id, customer_id, status, total_amount, " +
                    "total_currency, placed_utc, last_updated_utc, is_returned, returned_utc) " +
                    "VALUES ($1, $2, $3, $4::numeric, $5, $6::timestamptz, $7::timestamptz, $8, $9::timestamptz)",
                    connection);
                insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("order_id").GetString()!));
                insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("customer_id").GetString()!));
                insert.Parameters.AddWithValue(row.GetProperty("status").GetString()!);
                insert.Parameters.AddWithValue(row.GetProperty("total_amount").GetString()!);
                insert.Parameters.AddWithValue(row.GetProperty("total_currency").GetString()!);
                insert.Parameters.AddWithValue(row.GetProperty("placed_utc").GetString()!);
                insert.Parameters.AddWithValue(row.GetProperty("last_updated_utc").GetString()!);
                insert.Parameters.AddWithValue(row.GetProperty("is_returned").GetBoolean());
                var returned = row.GetProperty("returned_utc");
                insert.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Text,
                    Value = returned.ValueKind == JsonValueKind.Null ? DBNull.Value : returned.GetString()!,
                });
                await insert.ExecuteNonQueryAsync();
            }
        }
        if (given.TryGetProperty("inventory_dashboard", out var inventories))
            await SeedInventoryDashboardAsync(connection, inventories);
        if (given.TryGetProperty("customer_summary", out var summaries))
            await SeedCustomerSummaryAsync(connection, summaries);
        if (given.TryGetProperty("order_throughput", out var buckets))
            await SeedOrderThroughputAsync(connection, buckets);
        if (given.TryGetProperty("order_detail", out var headers))
            await SeedOrderDetailAsync(connection, headers);
        if (given.TryGetProperty("order_detail_lines", out var lines))
            await SeedOrderDetailLinesAsync(connection, lines);
        if (given.TryGetProperty("order_detail_timeline", out var timeline))
            await SeedOrderDetailTimelineAsync(connection, timeline);
        if (log is null && given.TryGetProperty("events", out var events))
            await SeedEventsAsync(connection, events);
    }

    private static readonly string[] HeaderTexts =
    [
        "status", "placed_utc", "shipped_utc", "cancelled_utc", "completed_utc", "returned_utc",
        "total_amount", "total_currency", "shipping_address_street", "shipping_address_city",
        "shipping_address_postal_code", "shipping_address_country", "last_updated_utc",
    ];

    // Every column but the three ids goes as text, null where the seed says null, and PostgreSQL
    // casts each to its column, as the Rust runner binds them.
    private static async Task SeedOrderDetailAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var row in rows.EnumerateArray())
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO read_models.order_detail (tenant_id, order_id, customer_id, status, placed_utc, " +
                "shipped_utc, cancelled_utc, completed_utc, returned_utc, total_amount, total_currency, " +
                "shipping_address_street, shipping_address_city, shipping_address_postal_code, " +
                "shipping_address_country, last_updated_utc) VALUES ($1, $2, $3, $4, $5::timestamptz, " +
                "$6::timestamptz, $7::timestamptz, $8::timestamptz, $9::timestamptz, $10::numeric, $11, $12, " +
                "$13, $14, $15, $16::timestamptz)",
                connection);
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("tenant_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("order_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("customer_id").GetString()!));
            foreach (var column in HeaderTexts)
            {
                var value = row.GetProperty(column);
                insert.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Text,
                    Value = value.ValueKind == JsonValueKind.Null ? DBNull.Value : value.GetString()!,
                });
            }
            await insert.ExecuteNonQueryAsync();
        }
    }

    private static async Task SeedOrderDetailLinesAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var row in rows.EnumerateArray())
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO read_models.order_detail_lines (tenant_id, order_id, line_id, sku, quantity, " +
                "unit_price_amount, unit_price_currency) VALUES ($1, $2, $3, $4, $5, $6::numeric, $7)",
                connection);
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("tenant_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("order_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("line_id").GetString()!));
            insert.Parameters.AddWithValue(row.GetProperty("sku").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("quantity").GetInt32());
            insert.Parameters.AddWithValue(row.GetProperty("unit_price_amount").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("unit_price_currency").GetString()!);
            await insert.ExecuteNonQueryAsync();
        }
    }

    // The payload is JSON text cast to JSONB, so it is read back as PostgreSQL prints it.
    private static async Task SeedOrderDetailTimelineAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var row in rows.EnumerateArray())
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO read_models.order_detail_timeline (tenant_id, order_id, global_position, " +
                "event_type, occurred_utc, payload) VALUES ($1, $2, $3, $4, $5::timestamptz, $6::jsonb)",
                connection);
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("tenant_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("order_id").GetString()!));
            insert.Parameters.AddWithValue(row.GetProperty("global_position").GetInt64());
            insert.Parameters.AddWithValue(row.GetProperty("event_type").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("occurred_utc").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("payload").GetString()!);
            await insert.ExecuteNonQueryAsync();
        }
    }

    // A row written straight into the event log, past every check an append makes, as the Rust
    // runner writes it: the payload and the metadata are JSON cast to JSONB, a row with no version
    // takes the one after the last row seeded for its stream, and "times" writes it that many times
    // over, each copy at the next version under an event id of its own.
    private static async Task SeedEventsAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var (row, stream, version, times) in EventSeed.Read(rows))
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO event_store.events (stream_id, stream_version, event_id, event_type, event_version, " +
                "payload, metadata, occurred_utc) SELECT $1, $2 + copy, gen_random_uuid(), $3, $4, $5::jsonb, " +
                "$6::jsonb, $7::timestamptz FROM generate_series(0, $8 - 1) AS copy",
                connection);
            insert.Parameters.AddWithValue(stream);
            insert.Parameters.AddWithValue(version);
            insert.Parameters.AddWithValue(row.GetProperty("event_type").GetString()!);
            insert.Parameters.AddWithValue(checked((short)row.GetProperty("event_version").GetInt32()));
            insert.Parameters.AddWithValue(row.GetProperty("payload").GetRawText());
            insert.Parameters.AddWithValue(row.GetProperty("metadata").GetRawText());
            insert.Parameters.AddWithValue(row.GetProperty("occurred_utc").GetString()!);
            insert.Parameters.AddWithValue(times);
            await insert.ExecuteNonQueryAsync();
        }
    }

    private static async Task SeedInventoryDashboardAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var row in rows.EnumerateArray())
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO read_models.inventory_dashboard (tenant_id, inventory_id, sku, on_hand_quantity, " +
                "reserved_quantity, last_updated_utc) VALUES ($1, $2, $3, $4, $5, $6::timestamptz)",
                connection);
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("tenant_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("inventory_id").GetString()!));
            insert.Parameters.AddWithValue(row.GetProperty("sku").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("on_hand_quantity").GetInt32());
            insert.Parameters.AddWithValue(row.GetProperty("reserved_quantity").GetInt32());
            insert.Parameters.AddWithValue(row.GetProperty("last_updated_utc").GetString()!);
            await insert.ExecuteNonQueryAsync();
        }
    }

    private static async Task SeedCustomerSummaryAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var row in rows.EnumerateArray())
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO read_models.customer_summary (tenant_id, customer_id, order_count, " +
                "lifetime_value_amount, lifetime_value_currency, last_order_utc, last_updated_utc) " +
                "VALUES ($1, $2, $3, $4::numeric, $5, $6::timestamptz, $7::timestamptz)",
                connection);
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("tenant_id").GetString()!));
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("customer_id").GetString()!));
            insert.Parameters.AddWithValue(row.GetProperty("order_count").GetInt32());
            insert.Parameters.AddWithValue(row.GetProperty("lifetime_value_amount").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("lifetime_value_currency").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("last_order_utc").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("last_updated_utc").GetString()!);
            await insert.ExecuteNonQueryAsync();
        }
    }

    private static async Task SeedOrderThroughputAsync(NpgsqlConnection connection, JsonElement rows)
    {
        foreach (var row in rows.EnumerateArray())
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO read_models.order_throughput (tenant_id, second_utc, count) " +
                "VALUES ($1, $2::timestamptz, $3)",
                connection);
            insert.Parameters.AddWithValue(Guid.Parse(row.GetProperty("tenant_id").GetString()!));
            insert.Parameters.AddWithValue(row.GetProperty("second_utc").GetString()!);
            insert.Parameters.AddWithValue(row.GetProperty("count").GetInt64());
            await insert.ExecuteNonQueryAsync();
        }
    }

    private static async Task<List<StoredEvent>> StoredEventsAsync(string connectionString)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var select = new NpgsqlCommand(
            "SELECT event_type, metadata->>'actor_id', metadata->>'source', metadata->>'idempotency_key' " +
            "FROM event_store.events ORDER BY global_position", connection);
        await using var reader = await select.ExecuteReaderAsync();
        var stored = new List<StoredEvent>();
        while (await reader.ReadAsync())
        {
            stored.Add(new StoredEvent(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3)));
        }
        return stored;
    }

    private static string? EventsMismatch(JsonElement expected, List<StoredEvent> stored)
    {
        var wanted = expected.EnumerateArray()
            .Select(item => new StoredEvent(
                item.GetProperty("event_type").GetString()!,
                Optional(item, "actor_id"),
                Optional(item, "source"),
                Optional(item, "idempotency_key")))
            .ToList();
        return wanted.SequenceEqual(stored) ? null : $"stored {Describe(stored)}, expected {Describe(wanted)}";

        static string? Optional(JsonElement item, string name)
            => item.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;
    }

    private static string Describe(List<StoredEvent> events)
        => "[" + string.Join(", ", events.Select(e => $"{e.EventType}({e.ActorId}, {e.Source}, {e.IdempotencyKey})")) + "]";

    private static int Report(List<Verdict> verdicts)
    {
        foreach (var verdict in verdicts.Where(verdict => verdict.Classification == Classification.Unexplained))
        {
            Console.WriteLine($"UNEXPLAINED  {verdict.Label}");
            Console.WriteLine($"  C# answered: {verdict.Actual}");
            Console.WriteLine($"  because:     {verdict.Reason}");
        }
        foreach (var verdict in verdicts.Where(verdict => verdict.Classification == Classification.Explained))
        {
            Console.WriteLine($"explained    {verdict.Label}");
            Console.WriteLine($"  {verdict.Reason}");
        }
        Console.WriteLine();
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"checks {verdicts.Count(v => v.Classification != Classification.Impossible)}, matched {verdicts.Count(v => v.Classification == Classification.Matched)}, " +
            $"explained {verdicts.Count(v => v.Classification == Classification.Explained)}, " +
            $"unexplained {verdicts.Count(v => v.Classification == Classification.Unexplained)}, " +
            $"left out {verdicts.Count(v => v.Classification == Classification.Impossible)}"));
        return verdicts.Any(verdict => verdict.Classification == Classification.Unexplained) ? 1 : 0;
    }

    private sealed record Answer(int Status, string? ContentType, string Body)
    {
        public string Describe()
            => $"{Status} {ContentType ?? "(no Content-Type)"} {(Body.Length > 300 ? Body[..300] + "..." : Body)}";
    }

    // Impossible: the exchange asks for a stream the event store cannot hold, so it was not sent.
    private enum Classification { Matched, Explained, Unexplained, Impossible }

    private sealed record Verdict(string Label, Classification Classification, string? Actual = null, string? Reason = null);
}

internal sealed record StoredEvent(string EventType, string? ActorId, string? Source, string? IdempotencyKey);
