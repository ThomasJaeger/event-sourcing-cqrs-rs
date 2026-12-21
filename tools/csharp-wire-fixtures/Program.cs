using System.Text.Json;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Domain.Access;
using EventSourcingCqrs.Domain.Access.Events;
using EventSourcingCqrs.Domain.Billing;
using EventSourcingCqrs.Domain.Billing.Events;
using EventSourcingCqrs.Domain.Fulfillment;
using EventSourcingCqrs.Domain.Fulfillment.Events;
using EventSourcingCqrs.Domain.Sales;
using EventSourcingCqrs.Domain.Sales.Events;
using EventSourcingCqrs.Domain.SharedKernel;
using EventSourcingCqrs.Infrastructure.Versioning;

// Golden wire fixtures for the Rust port. Every value below is fixed, so a rerun against an
// unchanged C# repository reproduces the files byte for byte. Each fixture is the exact compact
// JSON the C# event store hands to its driver; manifest.json says which event type and schema
// version each file was written as.
if (args.Length != 1)
{
    Console.Error.WriteLine("usage: dotnet run -- <output-directory>");
    return 2;
}

var outputDirectory = Path.GetFullPath(args[0]);
Directory.CreateDirectory(outputDirectory);
var options = EventStoreJsonOptions.Create();
// The manifest and the stream id table are listings for people and tests to read, so they are
// indented. The event and metadata fixtures stay compact: they are the bytes the store holds.
var listing = new JsonSerializerOptions
{
    PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
    WriteIndented = true,
};

var orderId = Guid.Parse("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10");
var customerId = Guid.Parse("a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55");
var lineId = Guid.Parse("0b7e3f9d-2c41-4a8e-b6d5-71f0a9c2e384");
var userId = Guid.Parse("c5e8a2d1-7f3b-4c69-a0e4-9d2b6f81c7a3");
var secondLineId = Guid.Parse("5d8c2a17-6e4f-4b93-a1c0-8f2e7d6b4a39");
var inventoryId = Guid.Parse("4e1c9b72-3a5d-4f80-9c6e-2b7d8a1f5e34");
var shipmentId = Guid.Parse("8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58");
var paymentId = Guid.Parse("5a7d2e9c-1b4f-4c83-9e60-f3a8b1c6d247");
var usd = Currency.USD;

// Seven fractional digits is the most a DateTime carries; one timestamp without a fraction
// pins the shape System.Text.Json writes when the fraction is zero.
var drafted = Utc("2026-03-14T09:26:53.5897932Z");
var added = Utc("2026-03-14T09:27:10.25Z");
var removed = Utc("2026-03-14T09:28:00Z");
var addressSet = Utc("2026-03-14T09:29:30.000001Z");
var placed = Utc("2026-03-14T09:30:05.1234567Z");
var cancelled = Utc("2026-03-15T11:00:00.5Z");
var shipped = Utc("2026-03-16T08:15:42.987654Z");
var completed = Utc("2026-03-18T17:45:00.1Z");
var inventoryCreated = Utc("2026-03-10T08:00:00Z");
var inventoryAdjusted = Utc("2026-03-10T08:05:12.3Z");
var inventoryReserved = Utc("2026-03-14T09:30:06.0000001Z");
var inventoryReleased = Utc("2026-03-15T11:00:01.75Z");
var shipmentScheduled = Utc("2026-03-14T09:30:07.5Z");
var shipmentDispatched = Utc("2026-03-16T08:15:40Z");
var shipmentDelivered = Utc("2026-03-18T17:44:59.999Z");
var shipmentReturned = Utc("2026-03-25T10:00:00.12Z");
var paymentAuthorized = Utc("2026-03-14T09:30:06.25Z");
var paymentCaptured = Utc("2026-03-16T08:15:41.5Z");
var paymentRefunded = Utc("2026-03-26T09:00:00Z");
var paymentVoided = Utc("2026-03-15T11:00:02.001Z");

var manifest = new List<FixtureEntry>();

WriteEvent("OrderDrafted.v2.json", "OrderDrafted", 2,
    new OrderDrafted(orderId, customerId, drafted, "Api"));

// The historical shape. The current V1 record declares Channel as an optional init member, so
// C# writes "channel": null for it; rows from before the member existed carry no key at all.
WriteEvent("OrderDrafted.v1.json", "OrderDrafted", 1,
    new OrderDraftedV1(orderId, customerId, drafted));

// Non-ASCII and HTML-sensitive characters exercise the pinned JavaScriptEncoder.Default.
WriteEvent("OrderLineAdded.v1.json", "OrderLineAdded", 1,
    new OrderLineAdded(orderId, lineId, "SKU-Ä&+<1>", 3, new Money(12.50m, usd), added));

WriteEvent("OrderLineRemoved.v1.json", "OrderLineRemoved", 1,
    new OrderLineRemoved(orderId, lineId, removed));

WriteEvent("ShippingAddressSet.v1.json", "ShippingAddressSet", 1,
    new ShippingAddressSet(orderId, new Address("Bahnhofstrasse 1", "Zürich", "8001", "CH"), addressSet));

WriteEvent("OrderPlaced.v1.json", "OrderPlaced", 1,
    new OrderPlaced(orderId, customerId, new Money(37.50m, usd), placed));

// The largest amount the shared monetary contract admits: eighteen significant digits, past
// what a double holds exactly.
WriteEvent("OrderPlaced.max-amount.v1.json", "OrderPlaced", 1,
    new OrderPlaced(orderId, customerId, new Money(99_999_999_999_999.9999m, usd), placed));

WriteEvent("OrderCancelled.v1.json", "OrderCancelled", 1,
    new OrderCancelled(orderId, "Customer changed their mind", userId, cancelled));

WriteEvent("OrderShipped.v1.json", "OrderShipped", 1,
    new OrderShipped(orderId, "UPS", "1Z999AA10123456784", shipped));

WriteEvent("OrderCompleted.v1.json", "OrderCompleted", 1,
    new OrderCompleted(orderId, completed));

// Fulfillment. A negative delta pins the sign; a reservation and a shipment line name the order
// line they serve.
WriteEvent("InventoryCreated.v1.json", "InventoryCreated", 1,
    new InventoryCreated(inventoryId, "SKU-1001", inventoryCreated));

WriteEvent("InventoryAdjusted.v1.json", "InventoryAdjusted", 1,
    new InventoryAdjusted(inventoryId, "SKU-1001", -3, "Cycle count: 3 units damaged", inventoryAdjusted));

WriteEvent("InventoryReserved.v1.json", "InventoryReserved", 1,
    new InventoryReserved(inventoryId, orderId, lineId, "SKU-1001", 3, inventoryReserved));

WriteEvent("InventoryReleased.v1.json", "InventoryReleased", 1,
    new InventoryReleased(inventoryId, orderId, lineId, "Order cancelled", inventoryReleased));

WriteEvent("ShipmentScheduled.v1.json", "ShipmentScheduled", 1,
    new ShipmentScheduled(
        shipmentId,
        orderId,
        new Address("Bahnhofstrasse 1", "Zürich", "8001", "CH"),
        [
            new ShipmentLine(orderId, lineId, "SKU-1001", 3),
            new ShipmentLine(orderId, secondLineId, "SKU-Ä&+<2>", 1),
        ],
        shipmentScheduled));

WriteEvent("ShipmentDispatched.v1.json", "ShipmentDispatched", 1,
    new ShipmentDispatched(shipmentId, "UPS 1Z999AA10123456784", shipmentDispatched));

WriteEvent("ShipmentDelivered.v1.json", "ShipmentDelivered", 1,
    new ShipmentDelivered(shipmentId, shipmentDelivered));

WriteEvent("ShipmentReturned.v1.json", "ShipmentReturned", 1,
    new ShipmentReturned(shipmentId, "Arrived damaged", shipmentReturned));

// Billing. The yen authorization pins a currency whose minor unit is zero.
WriteEvent("PaymentAuthorized.v1.json", "PaymentAuthorized", 1,
    new PaymentAuthorized(paymentId, orderId, new Money(37.50m, usd), "card-on-file-4242", paymentAuthorized));

WriteEvent("PaymentAuthorized.jpy.v1.json", "PaymentAuthorized", 1,
    new PaymentAuthorized(paymentId, orderId, new Money(4500m, Currency.JPY), "card-on-file-4242", paymentAuthorized));

WriteEvent("PaymentCaptured.v1.json", "PaymentCaptured", 1,
    new PaymentCaptured(paymentId, new Money(37.50m, usd), paymentCaptured));

WriteEvent("PaymentRefunded.v1.json", "PaymentRefunded", 1,
    new PaymentRefunded(paymentId, new Money(37.50m, usd), "Returned: arrived damaged", paymentRefunded));

WriteEvent("PaymentVoided.v1.json", "PaymentVoided", 1,
    new PaymentVoided(paymentId, "Order cancelled", paymentVoided));

// Access. Role has no string converter, so C# writes its number. One fixture per member pins
// the numbering.
WriteEvent("RoleAssigned.v1.json", "RoleAssigned", 1,
    new RoleAssigned(userId, Role.Admin));

WriteEvent("RoleAssigned.customer.v1.json", "RoleAssigned", 1,
    new RoleAssigned(userId, Role.Customer));

WriteEvent("RoleAssigned.system.v1.json", "RoleAssigned", 1,
    new RoleAssigned(userId, Role.System));

WriteEvent("RoleRevoked.v1.json", "RoleRevoked", 1,
    new RoleRevoked(userId, Role.Support));

var tenant = TenantId.From(Guid.Parse("3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650"));
WriteMetadata("EventMetadata.full.json",
    new EventMetadata(
        EventId: Guid.Parse("e0a9c3f7-5b21-4d84-a6e2-13f8b7c9d042"),
        CorrelationId: Guid.Parse("71c2e8b4-9a3d-4f05-b7e6-c0d1a2f3e495"),
        CausationId: Guid.Parse("98d3f1a6-2e7c-4b59-8a04-d6e5c7b2f1a3"),
        ActorId: userId,
        Source: "Api",
        OccurredUtc: placed,
        Tenant: tenant)
    {
        IdempotencyKey = "place-order-42",
        CommandFingerprint = "3f1a9c0e"
    });

WriteMetadata("EventMetadata.minimal.json",
    new EventMetadata(
        EventId: Guid.Parse("e0a9c3f7-5b21-4d84-a6e2-13f8b7c9d042"),
        CorrelationId: Guid.Parse("71c2e8b4-9a3d-4f05-b7e6-c0d1a2f3e495"),
        CausationId: Guid.Parse("98d3f1a6-2e7c-4b59-8a04-d6e5c7b2f1a3"),
        ActorId: userId,
        Source: "Workers",
        OccurredUtc: removed,
        Tenant: WellKnownTenants.Default));

// A stream id is the one store key C# derives from a type name: the aggregate's class name,
// lowercased. A Rust aggregate spells its prefix by hand, so each one is checked against these.
WriteStreamIds("StreamIds.json",
[
    StreamIdOf<Order>(WellKnownTenants.Default, orderId),
    StreamIdOf<Order>(tenant, orderId),
    StreamIdOf<Inventory>(WellKnownTenants.Default, inventoryId),
    StreamIdOf<Inventory>(tenant, inventoryId),
    StreamIdOf<Shipment>(WellKnownTenants.Default, shipmentId),
    StreamIdOf<Shipment>(tenant, shipmentId),
    StreamIdOf<Payment>(WellKnownTenants.Default, paymentId),
    StreamIdOf<Payment>(tenant, paymentId),
    StreamIdOf<UserRoles>(WellKnownTenants.Default, userId),
    StreamIdOf<UserRoles>(tenant, userId),
]);

File.WriteAllText(
    Path.Combine(outputDirectory, "manifest.json"),
    JsonSerializer.Serialize(manifest, listing) + "\n");

Console.WriteLine($"Wrote {manifest.Count} fixtures to {outputDirectory}");
return 0;

void WriteEvent(string file, string eventType, int eventVersion, IDomainEvent payload)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(payload, payload.GetType(), options));
    manifest.Add(new FixtureEntry(file, "event", eventType, eventVersion));
}

void WriteMetadata(string file, EventMetadata metadata)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(metadata, options));
    manifest.Add(new FixtureEntry(file, "metadata", null, null));
}

void WriteStreamIds(string file, StreamIdEntry[] entries)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(entries, listing) + "\n");
    manifest.Add(new FixtureEntry(file, "stream_ids", null, null));
}

static StreamIdEntry StreamIdOf<TAggregate>(TenantId tenant, Guid id)
    where TAggregate : AggregateRoot
    => new(typeof(TAggregate).Name, tenant.Value, id, StreamId.ForAggregate<TAggregate>(tenant, id).Value);

static DateTime Utc(string iso)
    => DateTime.Parse(iso, null, System.Globalization.DateTimeStyles.AdjustToUniversal
        | System.Globalization.DateTimeStyles.AssumeUniversal);

internal sealed record FixtureEntry(string File, string Kind, string? EventType, int? EventVersion);

internal sealed record StreamIdEntry(string Aggregate, Guid Tenant, Guid Id, string StreamId);
