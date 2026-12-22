using System.Text.Json;
using EventSourcingCqrs.Application;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Infrastructure.EventStore.SqlServer;
using EventSourcingCqrs.Infrastructure.Versioning;
using EventSourcingCqrs.ProcessManagers;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment;
using EventSourcingCqrs.ProcessManagers.Returns;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace CrossChecks;

// C#'s SQL Server adapter, registered as its Workers host registers it. Only the two ends that
// lead out of the adapter are replaced: the dispatcher the outbox processor feeds and the bus the
// delay-queue processor sends to, each of which records what it is handed.
internal sealed class CSharpHost : IAsyncDisposable
{
    private readonly ServiceProvider _services;

    public CSharpHost(string connectionString)
    {
        ConnectionString = connectionString;
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAggregateEventSchema();
        services.AddSingleton<IProcessManagerEventTypeProvider, OrderFulfillmentEventTypeProvider>();
        services.AddSingleton<IProcessManagerEventTypeProvider, ReturnEventTypeProvider>();
        services.AddSingleton<ICommandTypeProvider, OrderFulfillmentCommandTypeProvider>();
        services.AddSingleton<IMessageDispatcher>(Dispatched);
        services.AddSingleton<ICausedCommandBus>(Sent);
        services.AddSqlServerEventStore(options => options.ConnectionString = connectionString);
        services.AddSqlServerOutboxProcessor();
        services.AddSqlServerDelayQueueProcessor();
        _services = services.BuildServiceProvider();
    }

    public string ConnectionString { get; }
    public RecordingDispatcher Dispatched { get; } = new();
    public RecordingBus Sent { get; } = new();

    public CSharpEvents Events => new(
        _services.GetRequiredService<IEventStore>(), _services.GetRequiredService<JsonSerializerOptions>(),
        _services.GetRequiredService<EventUpcasterPipeline>(),
        _services.GetRequiredService<ProcessManagerEventTypeRegistry>());
    public IIdempotencyStore Keys => _services.GetRequiredService<IIdempotencyStore>();
    public IDelayQueue Delays => _services.GetRequiredService<IDelayQueue>();

    // The hosted services are resolved and never started, so each batch runs when a check asks.
    public Task<int> RelayAsync()
        => _services.GetServices<IHostedService>().OfType<SqlServerOutboxProcessor>().Single()
            .ProcessBatchAsync(CancellationToken.None);

    public Task<int> RunDueAsync()
        => _services.GetServices<IHostedService>().OfType<SqlServerDelayQueueProcessor>().Single()
            .ProcessBatchAsync(CancellationToken.None);

    public static async Task<IReadOnlyList<string>> MigrateAsync(string connectionString)
    {
        var log = new List<string>();
        await new SqlServerMigrationRunner(
                EventStoreSqlServerMigrations.Assembly, EventStoreSqlServerMigrations.ResourcePrefix)
            .RunPendingAsync(
                new SqlServerMigrationRunnerOptions { ConnectionString = connectionString, Log = log.Add },
                CancellationToken.None);
        return log;
    }

    // Every row a query answers, each cell as invariant text, for comparing rows whole.
    public async Task<List<string>> RowsAsync(string sql)
    {
        await using var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new SqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync();
        var rows = new List<string>();
        while (await reader.ReadAsync())
        {
            rows.Add(string.Join(" | ", Enumerable.Range(0, reader.FieldCount).Select(column =>
                $"{reader.GetName(column)}={Cell(reader.GetValue(column))}")));
        }
        return rows;
    }

    private static string Cell(object value) => value switch
    {
        DBNull => "NULL",
        DateTimeOffset instant => instant.ToString("O"),
        byte[] bytes => Convert.ToHexString(bytes),
        IFormattable formattable => formattable.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
        _ => value.ToString()!,
    };

    public ValueTask DisposeAsync() => _services.DisposeAsync();
}

internal sealed record SentCommand(
    ICommand Command, EventMetadata Causing, SystemActor Actor, string? IdempotencyKey);

internal sealed class RecordingBus : ICausedCommandBus
{
    public List<SentCommand> Commands { get; } = [];

    public Task SendAsync(
        ICommand command, EventMetadata causingEventMetadata, SystemActor actor, string? idempotencyKey,
        CancellationToken ct)
    {
        Commands.Add(new SentCommand(command, causingEventMetadata, actor, idempotencyKey));
        return Task.CompletedTask;
    }
}
