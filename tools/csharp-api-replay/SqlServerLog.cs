using System.Text.Json;
using EventSourcingCqrs.Infrastructure.EventStore.SqlServer;
using Microsoft.Data.SqlClient;
using Testcontainers.MsSql;

namespace CSharpApiReplay;

// The event store of C#'s Api on its SQL Server provider: SQL Server 2019 in a container, one
// database under every C# migration, emptied before each scenario because SQL Server takes
// seconds to make a database. The rows a scenario starts from go straight into it, as they go into
// PostgreSQL's.
internal sealed class SqlServerLog : IEventLog
{
    private const string Image = "mcr.microsoft.com/mssql/server:2019-latest";

    private readonly MsSqlContainer _container = new MsSqlBuilder(Image).Build();

    private string _connectionString = "";

    public IReadOnlyDictionary<string, string> Settings => new Dictionary<string, string>
    {
        ["EVENT_STORE_PROVIDER"] = "SqlServer",
        ["EVENT_STORE_CONNECTION_STRING"] = _connectionString,
    };

    public string EntryKey => "csharp_sqlserver";

    public static async Task<SqlServerLog> StartAsync()
    {
        var log = new SqlServerLog();
        await log._container.StartAsync();
        var server = log._container.GetConnectionString();
        await ExecuteAsync(server, "CREATE DATABASE [events]");
        await ExecuteAsync(server, "ALTER DATABASE [events] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE");
        log._connectionString = new SqlConnectionStringBuilder(server) { InitialCatalog = "events" }.ConnectionString;
        await new SqlServerMigrationRunner(
                EventStoreSqlServerMigrations.Assembly, EventStoreSqlServerMigrations.ResourcePrefix)
            .RunPendingAsync(
                new SqlServerMigrationRunnerOptions { ConnectionString = log._connectionString }, CancellationToken.None);
        return log;
    }

    public Task EmptyAsync()
        => ExecuteAsync(_connectionString, string.Concat(Tables.Select(table => $"TRUNCATE TABLE event_store.{table};")));

    private static readonly string[] Tables =
    [
        "events", "outbox", "outbox_quarantine", "command_idempotency", "command_intents",
        "delayed_commands", "delayed_commands_quarantine", "snapshots",
    ];

    public async Task<IReadOnlyCollection<string>> SeedAsync(JsonElement rows)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        foreach (var seed in EventSeed.Read(rows))
            await SeedEventAsync(connection, seed);
        return [];
    }

    private static async Task SeedEventAsync(SqlConnection connection, EventSeed seed)
    {
        var (row, stream, version, times) = seed;
        await using var insert = connection.CreateCommand();
        insert.CommandText =
            "INSERT INTO event_store.events (stream_id, stream_version, event_id, event_type, event_version, " +
            "payload, metadata, occurred_utc) " +
            "SELECT @stream, @version + copy.number, NEWID(), @type, @event_version, @payload, @metadata, " +
            "CONVERT(DATETIMEOFFSET, @occurred) " +
            "FROM (SELECT TOP (@times) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS number " +
            "FROM sys.all_columns) AS copy ORDER BY copy.number";
        insert.Parameters.AddWithValue("stream", stream);
        insert.Parameters.AddWithValue("version", version);
        insert.Parameters.AddWithValue("type", row.GetProperty("event_type").GetString()!);
        insert.Parameters.AddWithValue("event_version", row.GetProperty("event_version").GetInt16());
        insert.Parameters.AddWithValue("payload", row.GetProperty("payload").GetRawText());
        insert.Parameters.AddWithValue("metadata", row.GetProperty("metadata").GetRawText());
        insert.Parameters.AddWithValue("occurred", row.GetProperty("occurred_utc").GetString()!);
        insert.Parameters.AddWithValue("times", times);
        await insert.ExecuteNonQueryAsync();
    }

    public async Task<List<StoredEvent>> StoredEventsAsync()
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();
        await using var select = connection.CreateCommand();
        select.CommandText =
            "SELECT event_type, JSON_VALUE(metadata, '$.actor_id'), JSON_VALUE(metadata, '$.source'), " +
            "JSON_VALUE(metadata, '$.idempotency_key') FROM event_store.events ORDER BY global_position";
        await using var reader = await select.ExecuteReaderAsync();
        var stored = new List<StoredEvent>();
        while (await reader.ReadAsync())
            stored.Add(new StoredEvent(reader.GetString(0), Text(1), Text(2), Text(3)));
        return stored;

        string? Text(int column) => reader.IsDBNull(column) ? null : reader.GetString(column);
    }

    public ValueTask DisposeAsync() => _container.DisposeAsync();

    private static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }
}
