using System.Globalization;
using System.Text.Json;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using EventSourcingCqrs.Infrastructure.EventStore.DynamoDb;
using Microsoft.Extensions.Options;

namespace CSharpApiReplay;

// The event store of C#'s Api on its DynamoDB provider: LocalStack in a container and a table for
// every scenario. The rows a scenario starts from are put into it as C#'s append lays them out, three
// for each event and the counter moved past them, without the append's own checks, since a scenario
// may start from rows no append writes. LocalStack flushes each write to disk and is slow to write to
// a table with a stream, so its data stays in memory and the table is made without the stream, which
// the Api never reads.
internal sealed class DynamoDbLog : IEventLog
{
    private const string Image = "localstack/localstack:4.14.0";
    private const int Port = 4566;

    // LocalStack takes any key, but the SDK has to find one.
    private const string Credential = "test";

    // The most rows DynamoDB takes in one batch, and how many batches are on their way at once.
    private const int BatchSize = 25;
    private const int Batches = 8;

    private readonly IContainer _container;
    private AmazonDynamoDBClient? _client;
    private string _serviceUrl = "";
    private string _table = "";
    private int _tables;

    private DynamoDbLog(IContainer container) => _container = container;

    public IReadOnlyDictionary<string, string> Settings => new Dictionary<string, string>
    {
        ["EVENT_STORE_PROVIDER"] = "DynamoDb",
        ["EVENT_STORE_DYNAMODB_SERVICE_URL"] = _serviceUrl,
        ["EVENT_STORE_DYNAMODB_TABLE_NAME"] = _table,
    };

    public string EntryKey => "csharp_dynamodb";

    public static async Task<DynamoDbLog> StartAsync()
    {
        // The Api runs in this process and finds its key where a deployed host does.
        Environment.SetEnvironmentVariable("AWS_ACCESS_KEY_ID", Credential);
        Environment.SetEnvironmentVariable("AWS_SECRET_ACCESS_KEY", Credential);
        var log = new DynamoDbLog(new ContainerBuilder(Image)
            .WithEnvironment("SERVICES", "dynamodb")
            .WithEnvironment("DYNAMODB_IN_MEMORY", "1")
            .WithPortBinding(Port, assignRandomHostPort: true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Ready\\."))
            .Build());
        await log._container.StartAsync();
        log._serviceUrl = $"http://{log._container.Hostname}:{log._container.GetMappedPublicPort(Port)}";
        log._client = new AmazonDynamoDBClient(
            new BasicAWSCredentials(Credential, Credential),
            new AmazonDynamoDBConfig { ServiceURL = log._serviceUrl, AuthenticationRegion = "us-east-1" });
        return log;
    }

    public async Task EmptyAsync()
    {
        _table = $"exchange-{++_tables}";
        await _client!.CreateTableAsync(new CreateTableRequest
        {
            TableName = _table,
            AttributeDefinitions = [new("pk", ScalarAttributeType.S), new("sk", ScalarAttributeType.N)],
            KeySchema = [new("pk", KeyType.HASH), new("sk", KeyType.RANGE)],
            BillingMode = BillingMode.PAY_PER_REQUEST,
        });
        // C#'s own provisioner finds the table there and adds the counter.
        await new DynamoDbTableProvisioner(_client, Options.Create(new DynamoDbEventStoreOptions { TableName = _table }))
            .EnsureTableAsync(CancellationToken.None);
    }

    public async Task<IReadOnlyCollection<string>> SeedAsync(JsonElement rows)
    {
        var items = new List<Dictionary<string, AttributeValue>>();
        long position = 0;
        foreach (var (row, stream, first, times) in EventSeed.Read(rows))
        {
            for (var version = first; version < first + times; version++)
            {
                position++;
                var eventId = Guid.NewGuid().ToString();
                var type = row.GetProperty("event_type").GetString()!;
                var envelope = new Dictionary<string, AttributeValue>
                {
                    ["stream_id"] = Text(stream),
                    ["version"] = Number(version),
                    ["event_id"] = Text(eventId),
                    ["event_type"] = Text(type),
                    ["event_version"] = Number(row.GetProperty("event_version").GetInt16()),
                    ["payload"] = Text(row.GetProperty("payload").GetRawText()),
                    ["metadata"] = Text(row.GetProperty("metadata").GetRawText()),
                    ["occurred_utc"] = Text(row.GetProperty("occurred_utc").GetString()!),
                    ["position"] = Number(position),
                    ["type_name"] = Text(type),
                    ["tenant"] = Text(stream.Split(':') is [_, var tenant, _] ? tenant : Guid.Empty.ToString("N")),
                };
                items.Add(new(envelope) { ["pk"] = Text(stream), ["sk"] = Number(version) });
                items.Add(new(envelope)
                {
                    ["pk"] = Text("$log"),
                    ["sk"] = Number(position),
                    ["enqueued_utc"] = Number(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()),
                });
                items.Add(new() { ["pk"] = Text("$eid#" + eventId), ["sk"] = Number(0) });
            }
        }
        items.Add(new()
        {
            ["pk"] = Text("$counter"),
            ["sk"] = Number(0),
            ["current"] = Number(position),
            ["last_aggregate"] = Number(position),
        });
        await Parallel.ForEachAsync(
            items.Chunk(BatchSize), new ParallelOptions { MaxDegreeOfParallelism = Batches }, PutAsync);
        return [];
    }

    private async ValueTask PutAsync(Dictionary<string, AttributeValue>[] items, CancellationToken ct)
    {
        var written = await _client!.BatchWriteItemAsync(new BatchWriteItemRequest
        {
            RequestItems = new()
            {
                [_table] = items.Select(item => new WriteRequest(new PutRequest(item))).ToList(),
            },
        }, ct);
        if (written.UnprocessedItems is { Count: > 0 })
            throw new InvalidOperationException("LocalStack left rows of a batch unwritten.");
    }

    public async Task<List<StoredEvent>> StoredEventsAsync()
    {
        var stored = new List<StoredEvent>();
        var pages = _client!.Paginators.Query(new QueryRequest
        {
            TableName = _table,
            KeyConditionExpression = "pk = :log",
            ExpressionAttributeValues = new() { [":log"] = Text("$log") },
            ConsistentRead = true,
        });
        await foreach (var row in pages.Responses.SelectMany(page => page.Items))
        {
            using var metadata = JsonDocument.Parse(row["metadata"].S);
            stored.Add(new StoredEvent(
                row["event_type"].S, Member("actor_id"), Member("source"), Member("idempotency_key")));

            string? Member(string name)
                => metadata.RootElement.TryGetProperty(name, out var value) ? value.GetString() : null;
        }
        return stored;
    }

    public async ValueTask DisposeAsync()
    {
        _client?.Dispose();
        await _container.DisposeAsync();
    }

    private static AttributeValue Text(string value) => new() { S = value };

    private static AttributeValue Number(long value) => new() { N = value.ToString(CultureInfo.InvariantCulture) };
}
