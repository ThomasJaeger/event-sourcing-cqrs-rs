using System.Globalization;
using System.Text.Json;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using EventSourcingCqrs.Application;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Infrastructure.EventStore.DynamoDb;
using EventSourcingCqrs.Infrastructure.Versioning;
using EventSourcingCqrs.ProcessManagers;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment;
using EventSourcingCqrs.ProcessManagers.Returns;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace CrossChecks;

// C#'s DynamoDB adapter, registered as its Workers host registers it. Only the two ends that lead
// out of the adapter are replaced: the dispatcher the stream's service feeds, which records what it is
// handed, and the checkpoint table, which is kept in memory.
internal sealed class CSharpHost(string serviceUrl, string table) : IAsyncDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    private readonly ServiceProvider _services = Compose(serviceUrl, table, new RecordingDispatcher(), new KeptCheckpoint(0));

    public CSharpEvents Events => new(
        _services.GetRequiredService<IEventStore>(), _services.GetRequiredService<JsonSerializerOptions>(),
        _services.GetRequiredService<EventUpcasterPipeline>(),
        _services.GetRequiredService<ProcessManagerEventTypeRegistry>());

    public Task ProvisionAsync()
        => _services.GetRequiredService<DynamoDbTableProvisioner>().EnsureTableAsync(CancellationToken.None);

    // Runs the dispatch from a checkpoint until it has recorded so many events as delivered.
    public async Task<(List<OutboxMessage> Delivered, long Checkpoint)> FollowAsync(long after, int events)
    {
        var (dispatched, checkpoint) = (new RecordingDispatcher(), new KeptCheckpoint(after));
        await using var services = Compose(serviceUrl, table, dispatched, checkpoint);
        var dispatch = services.GetServices<IHostedService>().OfType<DynamoDbStreamDispatchService>().Single();
        await dispatch.StartAsync(CancellationToken.None);
        try
        {
            for (var delivered = 0; delivered < events; delivered++)
            {
                if (!await checkpoint.Delivered.WaitAsync(Timeout))
                    throw new CheckFailed($"C#'s dispatch delivered {delivered} of {events} events");
            }
        }
        finally
        {
            await dispatch.StopAsync(CancellationToken.None);
        }
        return (dispatched.Messages, checkpoint.Position);
    }

    // The first event a dispatch at a checkpoint has yet to deliver, as C#'s status command finds it.
    public async Task<long?> PendingAsync(long after)
        => (await _services.GetRequiredService<IDispatchHealthReader>()
            .ReadDispatchAsync(new ConsumerProgress(DynamoDbStreamDispatchService.CheckpointName, after, null), CancellationToken.None))
            .PendingPosition;

    // Every row as the table holds it, in the order of the positions the events have, for comparing
    // tables whole. What no two writers share is masked: the ids, the streams they make, and the
    // instant a row was written.
    public async Task<List<string>> RowsAsync()
    {
        var client = _services.GetRequiredService<IAmazonDynamoDB>();
        var (rows, request) = (new List<Dictionary<string, AttributeValue>>(), new ScanRequest(table) { ConsistentRead = true });
        do
        {
            var page = await client.ScanAsync(request);
            rows.AddRange(page.Items ?? []);
            request.ExclusiveStartKey = page.LastEvaluatedKey;
        }
        while (request.ExclusiveStartKey is { Count: > 0 });

        var masks = new Dictionary<string, string>();
        foreach (var logged in rows.Where(row => row["pk"].S == "$log"))
        {
            masks[logged["event_id"].S] = $"event-{logged["position"].N}";
            masks[logged["stream_id"].S.Split(':')[^1]] = $"stream-{logged["position"].N}";
        }
        var texts = new List<string>();
        foreach (var row in rows)
        {
            if (row.TryGetValue("enqueued_utc", out var enqueued))
            {
                var age = DateTimeOffset.UtcNow - DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(enqueued.N, CultureInfo.InvariantCulture));
                if (age < TimeSpan.FromMinutes(-1) || age > TimeSpan.FromMinutes(10))
                    throw new CheckFailed($"a row says it was written {age} ago");
                row["enqueued_utc"] = new AttributeValue { N = "0" };
            }
            var text = string.Join(", ", row.OrderBy(member => member.Key, StringComparer.Ordinal)
                .Select(member => $"{member.Key}={(member.Value.S is { } s ? $"'{s}'" : member.Value.N)}"));
            texts.Add(masks.Aggregate(text, (masked, mask) => masked.Replace(mask.Key, mask.Value, StringComparison.Ordinal)));
        }
        texts.Sort(StringComparer.Ordinal);
        return texts;
    }

    private static ServiceProvider Compose(
        string serviceUrl, string table, RecordingDispatcher dispatched, KeptCheckpoint checkpoint)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAggregateEventSchema();
        services.AddSingleton<IProcessManagerEventTypeProvider, OrderFulfillmentEventTypeProvider>();
        services.AddSingleton<IProcessManagerEventTypeProvider, ReturnEventTypeProvider>();
        services.AddSingleton<IMessageDispatcher>(dispatched);
        services.AddSingleton<ICheckpointStore>(checkpoint);
        services.AddDynamoDbEventStore(options =>
        {
            options.ServiceUrl = serviceUrl;
            options.TableName = table;
            options.AccessKeyId = Tables.Credential;
            options.SecretAccessKey = Tables.Credential;
        });
        services.AddDynamoDbStreamDispatchService();
        return services.BuildServiceProvider();
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();
}
