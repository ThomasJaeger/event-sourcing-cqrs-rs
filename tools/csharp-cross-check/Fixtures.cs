using System.Text.Json;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Domain.Access;
using EventSourcingCqrs.Domain.Billing;
using EventSourcingCqrs.Domain.Fulfillment;
using EventSourcingCqrs.Domain.Sales;

namespace CrossChecks;

// Every event in fixtures/wire/csharp, addressed to a stream of its own for one writer. Two
// writers' events differ only in their ids, so once the ids are masked their rows must be equal.
internal sealed record Fixture(string Name, string EventType, int EventVersion, bool Workflow, string Payload)
{
    private static readonly TenantId OtherTenant =
        TenantId.From(Guid.Parse("3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650"));

    // Characters C#'s encoder escapes, so the metadata's text is compared under escaping too.
    private const string Source = "Api <é🚀>";

    public static readonly Fixture OrderPlaced = new(
        "", "OrderPlaced", 1, false,
        """{"order_id":"6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10","customer_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","total":{"amount":37.50,"currency":{"code":"USD","decimal_places":2},"is_negative":false,"is_zero":false},"placed_utc":"2026-03-14T09:30:05Z"}""");

    public static List<Fixture> ReadAll(string directory)
    {
        using var manifest = JsonDocument.Parse(ReadText(directory, "manifest.json"));
        return manifest.RootElement.EnumerateArray()
            .Select(entry => (
                Kind: entry.GetProperty("kind").GetString()!,
                File: entry.GetProperty("file").GetString()!,
                Entry: entry))
            .Where(entry => entry.Kind is "event" or "process_manager_event")
            .Select(entry => new Fixture(
                entry.File,
                entry.Entry.GetProperty("event_type").GetString()!,
                entry.Entry.GetProperty("event_version").GetInt32(),
                entry.Kind == "process_manager_event",
                ReadText(directory, entry.File)))
            .ToList();
    }

    public PeerEvent Addressed(int index, JsonSerializerOptions json)
    {
        // Every other fixture belongs to another tenant and came from a keyed command, so both
        // shapes of stream id and of metadata are written.
        var tenant = index % 2 == 0 ? WellKnownTenants.Default : OtherTenant;
        var id = Guid.NewGuid();
        var stream = Workflow
            ? StreamId.ForProcessManager(StreamPrefixes.OrderFulfillmentPm, tenant, id)
            : AggregateStream(tenant, id);
        var occurred = new DateTime(2026, 3, 14, 9, 30, 5, DateTimeKind.Utc).AddMicroseconds(123_456 * (index % 3));
        var metadata = new EventMetadata(
            Guid.NewGuid(), Guid.Parse("71c2e8b4-9a3d-4f05-b7e6-c0d1a2f3e495"),
            Guid.Parse("98d3f1a6-2e7c-4b59-8a04-d6e5c7b2f1a3"),
            Guid.Parse("c5e8a2d1-7f3b-4c69-a0e4-9d2b6f81c7a3"), Source, occurred, tenant)
        {
            IdempotencyKey = index % 2 == 0 ? null : $"key-{index}-é",
            CommandFingerprint = index % 2 == 0 ? null : "v1:3F1A9C0E",
        };
        return new PeerEvent(
            0, stream.Value, 1, metadata.EventId, EventType, EventVersion, Payload,
            JsonSerializer.Serialize(metadata, json), occurred);
    }

    private StreamId AggregateStream(TenantId tenant, Guid id) => EventType switch
    {
        _ when EventType.StartsWith("Order", StringComparison.Ordinal)
            || EventType.StartsWith("Shipping", StringComparison.Ordinal) => StreamId.ForAggregate<Order>(tenant, id),
        _ when EventType.StartsWith("Inventory", StringComparison.Ordinal) => StreamId.ForAggregate<Inventory>(tenant, id),
        _ when EventType.StartsWith("Shipment", StringComparison.Ordinal) => StreamId.ForAggregate<Shipment>(tenant, id),
        _ when EventType.StartsWith("Payment", StringComparison.Ordinal) => StreamId.ForAggregate<Payment>(tenant, id),
        _ when EventType.StartsWith("Role", StringComparison.Ordinal) => StreamId.ForAggregate<UserRoles>(tenant, id),
        _ => throw new InvalidOperationException($"No aggregate is known for {EventType}."),
    };

    private static string ReadText(string directory, string name) => File.ReadAllText(Path.Combine(directory, name));
}
