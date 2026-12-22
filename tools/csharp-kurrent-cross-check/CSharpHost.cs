using System.Text;
using System.Text.Json;
using EventSourcingCqrs.Application;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Infrastructure.EventStore.Kurrent;
using EventSourcingCqrs.Infrastructure.Versioning;
using EventSourcingCqrs.ProcessManagers;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment;
using EventSourcingCqrs.ProcessManagers.Returns;
using KurrentDB.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace CrossChecks;

// C#'s KurrentDB adapter, registered as its Workers host registers it. Only the two ends that lead
// out of the adapter are replaced: the dispatcher the subscription feeds, which records what it is
// handed, and the checkpoint table, which is kept in memory.
internal sealed class CSharpHost(string connectionString) : IAsyncDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private readonly ServiceProvider _services = Compose(connectionString, new RecordingDispatcher(), new KeptCheckpoint(0));

    public CSharpEvents Events => new(
        _services.GetRequiredService<IEventStore>(), _services.GetRequiredService<JsonSerializerOptions>(),
        _services.GetRequiredService<EventUpcasterPipeline>(),
        _services.GetRequiredService<ProcessManagerEventTypeRegistry>());

    // Runs the subscription from a checkpoint until it has recorded so many events as delivered.
    public async Task<(List<OutboxMessage> Delivered, long Checkpoint)> FollowAsync(long after, int events)
    {
        var (dispatched, checkpoint) = (new RecordingDispatcher(), new KeptCheckpoint(after));
        await using var services = Compose(connectionString, dispatched, checkpoint);
        var subscription = services.GetServices<IHostedService>().OfType<KurrentSubscriptionService>().Single();
        await subscription.StartAsync(CancellationToken.None);
        try
        {
            for (var delivered = 0; delivered < events; delivered++)
            {
                if (!await checkpoint.Delivered.WaitAsync(Timeout))
                    throw new CheckFailed($"C#'s subscription delivered {delivered} of {events} events");
            }
        }
        finally
        {
            await subscription.StopAsync(CancellationToken.None);
        }
        return (dispatched.Messages, checkpoint.Position);
    }

    // The first event a subscription at a checkpoint has yet to deliver, as C#'s status command finds it.
    public async Task<long?> PendingAsync(long after)
        => (await _services.GetRequiredService<IDispatchHealthReader>()
            .ReadDispatchAsync(new ConsumerProgress(KurrentSubscriptionService.CheckpointName, after, null), CancellationToken.None))
            .PendingPosition;

    // Every event as the node holds it, its bytes as text, for comparing records whole. The event's
    // id also stands in its metadata, so it is masked there and compared apart.
    public async Task<List<string>> RecordsAsync()
    {
        var records = new List<string>();
        await foreach (var resolved in _services.GetRequiredService<KurrentDBClient>().ReadAllAsync(
            Direction.Forwards, Position.Start, StreamFilter.RegularExpression("^[^$]")))
        {
            var record = resolved.Event;
            var id = record.EventId.ToString();
            var metadata = Encoding.UTF8.GetString(record.Metadata.Span);
            var masked = metadata.Replace($"\"event_id\":\"{id}\"", "\"event_id\":\"masked\"", StringComparison.Ordinal);
            if (masked == metadata)
                throw new CheckFailed($"the metadata of {record.EventType} does not hold the id KurrentDB does: {metadata}");
            records.Add(
                $"{record.EventType} at {record.EventNumber} as {record.ContentType}: " +
                $"{Encoding.UTF8.GetString(record.Data.Span)} | {masked}");
        }
        return records;
    }

    private static ServiceProvider Compose(
        string connectionString, RecordingDispatcher dispatched, KeptCheckpoint checkpoint)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAggregateEventSchema();
        services.AddSingleton<IProcessManagerEventTypeProvider, OrderFulfillmentEventTypeProvider>();
        services.AddSingleton<IProcessManagerEventTypeProvider, ReturnEventTypeProvider>();
        services.AddSingleton<IMessageDispatcher>(dispatched);
        services.AddSingleton<ICheckpointStore>(checkpoint);
        services.AddKurrentEventStore(options => options.ConnectionString = connectionString);
        services.AddKurrentSubscriptionService();
        return services.BuildServiceProvider();
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();
}
