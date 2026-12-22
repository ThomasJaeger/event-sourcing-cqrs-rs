using System.Buffers;
using System.Buffers.Binary;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using EventSourcingCqrs.Application;
using EventSourcingCqrs.Application.Authorization;
using EventSourcingCqrs.Application.Commands.Billing;
using EventSourcingCqrs.Application.Commands.Fulfillment;
using EventSourcingCqrs.Application.Commands.Sales;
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
using EventSourcingCqrs.Infrastructure.SignalR;
using EventSourcingCqrs.Infrastructure.Versioning;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment.Events;
using EventSourcingCqrs.ProcessManagers.Returns;
using EventSourcingCqrs.ProcessManagers.Returns.Events;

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

// Process managers. C# names a PM event by its type through the PM registry and stamps every one
// version 1, so the names here come from the registry the event store uses. The outcome enum has
// no string converter either, so each member gets a fixture.
var processManagerEvents = new ProcessManagerEventTypeRegistry();
foreach (var type in new OrderFulfillmentEventTypeProvider().GetEventTypes()
    .Concat(new ReturnEventTypeProvider().GetEventTypes()))
{
    processManagerEvents.Register(type);
}
var processManagerFixtures = new HashSet<Type>();

WriteProcessManagerEvent("OrderFulfillmentStarted.v1.json",
    new OrderFulfillmentStarted(orderId, new Money(37.50m, usd), paymentId));

WriteProcessManagerEvent("PaymentAuthorizationRecorded.v1.json",
    new PaymentAuthorizationRecorded());

WriteProcessManagerEvent("ReservationSucceeded.v1.json",
    new ReservationSucceeded(lineId, "SKU-1001", 3, inventoryId));

WriteProcessManagerEvent("ReservationFailed.v1.json",
    new ReservationFailed(secondLineId, "SKU-Ä&+<2>", 1, "No inventory mapping for SKU SKU-Ä&+<2>."));

WriteProcessManagerEvent("InventoryReservationsCompleted.v1.json",
    new InventoryReservationsCompleted());

WriteProcessManagerEvent("ShipmentSchedulingRequested.v1.json",
    new ShipmentSchedulingRequested(shipmentId));

WriteProcessManagerEvent("ShipmentDispatchRecorded.v1.json",
    new ShipmentDispatchRecorded());

WriteProcessManagerEvent("ShipmentDeliveryRecorded.v1.json",
    new ShipmentDeliveryRecorded());

WriteProcessManagerEvent("OrderFulfillmentCancellationStarted.v1.json",
    new OrderFulfillmentCancellationStarted("Order cancelled by customer."));

WriteProcessManagerEvent("ReservationReleased.v1.json",
    new ReservationReleased(lineId));

WriteProcessManagerEvent("PaymentVoidRequested.v1.json",
    new PaymentVoidRequested("Order fulfillment voided the authorized payment during compensation."));

WriteProcessManagerEvent("OrderFulfillmentCompleted.v1.json",
    new OrderFulfillmentCompleted(OrderFulfillmentOutcome.Completed));

WriteProcessManagerEvent("OrderFulfillmentCompleted.cancelled.v1.json",
    new OrderFulfillmentCompleted(OrderFulfillmentOutcome.Cancelled));

WriteProcessManagerEvent("ReturnProcessingStarted.v1.json",
    new ReturnProcessingStarted(orderId));

WriteProcessManagerEvent("InventoryRestockRecorded.v1.json",
    new InventoryRestockRecorded());

WriteProcessManagerEvent("PaymentVoidRecorded.v1.json",
    new PaymentVoidRecorded());

WriteProcessManagerEvent("ReturnProcessingCompleted.v1.json",
    new ReturnProcessingCompleted());

WriteProcessManagerEvent("ReturnProcessingStuck.v1.json",
    new ReturnProcessingStuck(
        $"Restock for order {orderId} could not complete: line {secondLineId:N}: no inventory mapping "
        + "for SKU SKU-Ä&+<2>. 1 line(s) were restocked and are not reversed."));

// A PM event type the providers register without a fixture here would reach the Rust port
// unchecked, so the run fails instead.
var unwritten = new OrderFulfillmentEventTypeProvider().GetEventTypes()
    .Concat(new ReturnEventTypeProvider().GetEventTypes())
    .Where(type => !processManagerFixtures.Contains(type))
    .Select(type => type.Name)
    .ToList();
if (unwritten.Count > 0)
{
    Console.Error.WriteLine($"No fixture for process-manager events: {string.Join(", ", unwritten)}");
    return 1;
}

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

// A process manager's prefix is a constant rather than a class name, and its stream is keyed by the
// order it serves. The listing names each one the way the Rust workflow crates do.
WriteProcessManagerStreamIds("ProcessManagerStreamIds.json",
[
    ProcessManagerStreamIdOf("OrderFulfillment", StreamPrefixes.OrderFulfillmentPm, WellKnownTenants.Default, orderId),
    ProcessManagerStreamIdOf("OrderFulfillment", StreamPrefixes.OrderFulfillmentPm, tenant, orderId),
    ProcessManagerStreamIdOf("Return", StreamPrefixes.ReturnPm, WellKnownTenants.Default, orderId),
    ProcessManagerStreamIdOf("Return", StreamPrefixes.ReturnPm, tenant, orderId),
]);

// A projection's live-update notification, as the C# publisher writes it for pg_notify on
// NotificationContract.ChannelName. A Rust projection sharing the database must publish the same
// bytes, or a C# web host's pages stop refreshing on changes the Rust edition made.
WriteNotification("NotificationEnvelope.order-list.json",
    new NotificationEnvelope(ProjectionNames.OrderList, customerId.ToString(), "OrderShipped", [], tenant));

// Command fingerprints (the C# reference's ADR 0016 receipts). A keyed command stores its
// fingerprint in command_intents and in the metadata of every event it records, and a retry of
// the same key with another fingerprint is refused. Either edition may retry a command the other
// one sent, so the Rust fingerprint must be these bytes. CommandFingerprint is internal to the
// Application assembly, so it is reached by reflection. The canonical text is the exact input to
// its hash, rebuilt here from its own serializer options and writer, and each entry is checked
// against Create itself before it is written.
var fingerprint = typeof(CommandBus).Assembly.GetType(
    "EventSourcingCqrs.Application.Pipelines.CommandFingerprint", throwOnError: true)!;
var createFingerprint = fingerprint.GetMethod("Create", BindingFlags.Public | BindingFlags.Static)!;
var canonicalOptions = (JsonSerializerOptions)fingerprint
    .GetField("Options", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;
var writeCanonical = fingerprint.GetMethod("WriteValue", BindingFlags.NonPublic | BindingFlags.Static)!;

var systemActorId = Guid.Parse("00000000-0000-0000-0000-00000000f001");
var awkwardText = "Customer's \"rush\" <order> & co + `tick` \\ \n\t\u0001 caf\u00e9 \U0001F600 \u2028";
var address = new Address("1 Main St", "Springfield", "62701", "US");
var awkwardAddress = new Address("M\u00fcllerstra\u00dfe 5 <b>", "Z\u00fcrich", "8001", "CH");
var shipmentLines = new List<ShipmentLine>
{
    new(orderId, lineId, "SKU-1001", 2),
    new(orderId, secondLineId, "SKU-2002", 1),
};
var fingerprintEntries = new List<CommandFingerprintEntry>();
foreach (var (command, actorId, mode) in new (ICommand, Guid, DispatchAuthorizationMode)[]
{
    (new DraftOrder(orderId, customerId), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new AddOrderLine(orderId, lineId, "SKU-1001", 3, new Money(37.50m, usd)), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new AddOrderLine(orderId, secondLineId, "SKU-\u00c4&+<2>", 1, new Money(99999999999999.9999m, usd)), userId, DispatchAuthorizationMode.None),
    (new AddOrderLine(orderId, lineId, "SKU-1001", 2, new Money(1500m, Currency.JPY)), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new AddOrderLine(orderId, lineId, "SKU-1001", 2, new Money(0.0000m, usd)), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new RemoveOrderLine(orderId, lineId), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new SetOrderShippingAddress(orderId, address), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new SetOrderShippingAddress(orderId, awkwardAddress), userId, DispatchAuthorizationMode.None),
    (new PlaceOrder(orderId), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new CancelOrder(orderId, awkwardText, userId), userId, DispatchAuthorizationMode.None),
    (new CancelOrder(orderId, "Payment authorization failed.", Guid.Empty), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new CancelOrder(orderId, "Changed my mind", customerId), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new ShipOrder(orderId, "UPS", "1Z999AA10123456784"), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new MarkOrderCompleted(orderId), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new CreateInventory(inventoryId, "SKU-1001"), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new AdjustInventory(inventoryId, -5, "Damaged in transit"), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new AdjustInventory(inventoryId, 3, awkwardText), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new ReserveInventory(inventoryId, orderId, lineId, 2), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new ReleaseInventory(inventoryId, lineId, "Order cancelled"), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new ScheduleShipment(shipmentId, orderId, address, shipmentLines), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new DispatchShipment(shipmentId, "CARRIER-REF-1"), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new DeliverShipment(shipmentId), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new ReturnShipment(shipmentId, "Wrong size"), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new AuthorizePayment(paymentId, orderId, new Money(120.5000m, usd), "system-orchestrated"), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new CapturePayment(paymentId), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new VoidPayment(paymentId, "Order cancelled"), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new RefundPayment(paymentId, "Refund requested"), userId, DispatchAuthorizationMode.AuthenticatedUser),
    (new TimeoutAwaitingPaymentForOrder(orderId), systemActorId, DispatchAuthorizationMode.SystemActor),
    (new TimeoutAwaitingDispatchForOrder(orderId), systemActorId, DispatchAuthorizationMode.SystemActor),
})
{
    var context = new FixtureCommandContext(actorId, mode);
    var canonical = CanonicalFingerprintInput(command, context);
    var expected = (string)createFingerprint.Invoke(null, [command, context])!;
    var rebuilt = "v1:" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
    if (rebuilt != expected)
    {
        Console.Error.WriteLine(
            $"The rebuilt fingerprint input for {command.GetType().Name} does not hash to CommandFingerprint.Create.");
        return 1;
    }
    fingerprintEntries.Add(new CommandFingerprintEntry(
        command.GetType().Name,
        command.GetType().FullName!,
        actorId,
        (int)mode,
        JsonSerializer.Serialize(command, command.GetType(), options),
        canonical,
        expected));
}
var commandTypes = typeof(CommandBus).Assembly.GetTypes()
    .Concat(typeof(TimeoutAwaitingPaymentForOrder).Assembly.GetTypes())
    .Where(type => type is { IsClass: true, IsAbstract: false } && typeof(ICommand).IsAssignableFrom(type))
    .Select(type => type.Name)
    .ToHashSet();
var unfingerprinted = commandTypes.Except(fingerprintEntries.Select(entry => entry.CommandType)).ToList();
if (unfingerprinted.Count > 0)
{
    Console.Error.WriteLine($"No fingerprint fixture for commands: {string.Join(", ", unfingerprinted)}");
    return 1;
}
File.WriteAllText(
    Path.Combine(outputDirectory, "CommandFingerprints.json"),
    JsonSerializer.Serialize(fingerprintEntries, listing) + "\n");
manifest.Add(new FixtureEntry("CommandFingerprints.json", "command_fingerprints", null, null));

// The per-order workflow lock (PostgresWorkflowLock): a transaction-scoped advisory lock keyed by
// the first eight bytes, big-endian, of the SHA-256 of the order's identity. The key derivation is
// inline in RunAsync, so it is restated here expression for expression. A Rust host takes the same
// lock under the same key, so C# and Rust hosts sharing a database exclude each other.
var lockEntries = new List<WorkflowLockEntry>();
foreach (var (lockTenant, lockOrder) in new[]
{
    (WellKnownTenants.Default, orderId),
    (tenant, orderId),
    (tenant, Guid.Parse("ffffffff-ffff-4fff-bfff-ffffffffffff")),
})
{
    var identity = $"order-workflow:{lockTenant.Value:N}:{lockOrder:N}";
    var key = BinaryPrimitives.ReadInt64BigEndian(SHA256.HashData(Encoding.UTF8.GetBytes(identity)));
    lockEntries.Add(new WorkflowLockEntry(lockTenant.Value, lockOrder, identity, key));
}
File.WriteAllText(
    Path.Combine(outputDirectory, "WorkflowLockKeys.json"),
    JsonSerializer.Serialize(lockEntries, listing) + "\n");
manifest.Add(new FixtureEntry("WorkflowLockKeys.json", "workflow_lock_keys", null, null));

// The authorization policy (ADR 0026): every permission in declaration order, what each role
// grants, and the permission each authorized command and query requires. The Rust edition keeps the
// same policy as data of its own, and a test there compares the two.
var applicationTypes = typeof(CommandBus).Assembly.GetTypes();
var authorization = new AuthorizationFixture(
    Enum.GetValues<Permission>().Select(permission => permission.ToString()).ToList(),
    Enum.GetValues<Role>()
        .Select(role => new RoleGrantEntry(
            role.ToString(),
            RolePermissionPolicy.Default[role].Order().Select(permission => permission.ToString()).ToList()))
        .ToList(),
    RequiredPermissions(applicationTypes, typeof(IAuthorizedCommand)),
    RequiredPermissions(applicationTypes, typeof(IAuthorizedQuery)));
File.WriteAllText(
    Path.Combine(outputDirectory, "Authorization.json"),
    JsonSerializer.Serialize(authorization, listing) + "\n");
manifest.Add(new FixtureEntry("Authorization.json", "authorization", null, null));

// The escaping of the pinned JavaScriptEncoder.Default, character by character: every code point
// through U+00FF, then one from each UTF-8 width, the line and paragraph separators, a
// byte-order mark, the replacement character, two noncharacters and the last code point. A store
// that keeps JSON as text holds these exact bytes, so the Rust edition writes them too. The
// fixture is the same object the Rust test builds, as System.Text.Json writes it.
var escaping = new StringBuilder();
for (var codePoint = 0; codePoint <= 0xFF; codePoint++)
{
    escaping.Append((char)codePoint);
}
foreach (var codePoint in new[]
{
    0x0100, 0x07FF, 0x0800, 0x200B, 0x2028, 0x2029, 0xD7FF, 0xE000, 0xF8FF, 0xF900, 0xFEFF,
    0xFFFD, 0xFFFE, 0xFFFF, 0x10000, 0x1F680, 0x10FFFF,
})
{
    escaping.Append(char.ConvertFromUtf32(codePoint));
}
File.WriteAllText(
    Path.Combine(outputDirectory, "JsonEscaping.json"),
    JsonSerializer.Serialize(new Dictionary<string, string> { ["text"] = escaping.ToString() }, options));
manifest.Add(new FixtureEntry("JsonEscaping.json", "json_escaping", null, null));

File.WriteAllText(
    Path.Combine(outputDirectory, "manifest.json"),
    JsonSerializer.Serialize(manifest, listing) + "\n");

Console.WriteLine($"Wrote {manifest.Count} fixtures to {outputDirectory}");
return 0;

// Every concrete type that implements the marker interface, with the permission its static
// RequiredPermission names, ordered by type name.
static List<RequiredPermissionEntry> RequiredPermissions(Type[] types, Type marker) =>
    types
        .Where(type => type is { IsClass: true, IsAbstract: false } && marker.IsAssignableFrom(type))
        .Select(type => new RequiredPermissionEntry(
            type.Name,
            type.GetProperty("RequiredPermission", BindingFlags.Public | BindingFlags.Static)!
                .GetValue(null)!
                .ToString()!))
        .OrderBy(entry => entry.Type, StringComparer.Ordinal)
        .ToList();

void WriteEvent(string file, string eventType, int eventVersion, IDomainEvent payload)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(payload, payload.GetType(), options));
    manifest.Add(new FixtureEntry(file, "event", eventType, eventVersion));
}

void WriteProcessManagerEvent(string file, IProcessManagerEvent payload)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(payload, payload.GetType(), options));
    manifest.Add(new FixtureEntry(
        file, "process_manager_event", processManagerEvents.NameFor(payload.GetType()), 1));
    processManagerFixtures.Add(payload.GetType());
}

void WriteNotification(string file, NotificationEnvelope envelope)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(envelope, NotificationContract.SerializerOptions));
    manifest.Add(new FixtureEntry(file, "notification", null, null));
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

void WriteProcessManagerStreamIds(string file, ProcessManagerStreamIdEntry[] entries)
{
    File.WriteAllText(
        Path.Combine(outputDirectory, file),
        JsonSerializer.Serialize(entries, listing) + "\n");
    manifest.Add(new FixtureEntry(file, "process_manager_stream_ids", null, null));
}

static ProcessManagerStreamIdEntry ProcessManagerStreamIdOf(
    string processManager, string prefix, TenantId tenant, Guid orderId)
    => new(processManager, tenant.Value, orderId, StreamId.ForProcessManager(prefix, tenant, orderId).Value);

static StreamIdEntry StreamIdOf<TAggregate>(TenantId tenant, Guid id)
    where TAggregate : AggregateRoot
    => new(typeof(TAggregate).Name, tenant.Value, id, StreamId.ForAggregate<TAggregate>(tenant, id).Value);

string CanonicalFingerprintInput(ICommand command, ICommandContext context)
{
    // CommandFingerprint.Create binds a system or user cancellation to the actor before hashing.
    if (command is CancelOrder cancel && context.AuthorizationMode != DispatchAuthorizationMode.None)
        command = cancel with { IssuedByUserId = context.ActorId };

    var bytes = new ArrayBufferWriter<byte>();
    using (var json = new Utf8JsonWriter(bytes))
    {
        json.WriteStartArray();
        json.WriteStringValue(context.ActorId);
        json.WriteNumberValue((int)context.AuthorizationMode);
        json.WriteStringValue(command.GetType().FullName);
        writeCanonical.Invoke(null,
            [json, JsonSerializer.SerializeToElement(command, command.GetType(), canonicalOptions)]);
        json.WriteEndArray();
    }
    return Encoding.UTF8.GetString(bytes.WrittenSpan);
}

static DateTime Utc(string iso)
    => DateTime.Parse(iso, null, System.Globalization.DateTimeStyles.AdjustToUniversal
        | System.Globalization.DateTimeStyles.AssumeUniversal);

internal sealed record FixtureEntry(string File, string Kind, string? EventType, int? EventVersion);

internal sealed record AuthorizationFixture(
    IReadOnlyList<string> Permissions,
    IReadOnlyList<RoleGrantEntry> Roles,
    IReadOnlyList<RequiredPermissionEntry> Commands,
    IReadOnlyList<RequiredPermissionEntry> Queries);

internal sealed record RoleGrantEntry(string Role, IReadOnlyList<string> Permissions);

internal sealed record RequiredPermissionEntry(string Type, string Permission);

internal sealed record StreamIdEntry(string Aggregate, Guid Tenant, Guid Id, string StreamId);

internal sealed record ProcessManagerStreamIdEntry(string ProcessManager, Guid Tenant, Guid Id, string StreamId);

internal sealed record CommandFingerprintEntry(
    string CommandType,
    string ClrType,
    Guid ActorId,
    int AuthorizationMode,
    string Stored,
    string Canonical,
    string Fingerprint);

internal sealed record WorkflowLockEntry(Guid Tenant, Guid OrderId, string Identity, long Key);

// The two members CommandFingerprint.Create reads are the actor and the authorization mode.
internal sealed class FixtureCommandContext(Guid actorId, DispatchAuthorizationMode mode) : ICommandContext
{
    public Guid CorrelationId => Guid.Empty;
    public Guid CausationCommandId => Guid.Empty;
    public Guid ActorId => actorId;
    public IReadOnlyCollection<Role> Roles => [];
    public DispatchAuthorizationMode AuthorizationMode => mode;
    public string ServiceName => "Fixtures";
    public string? IdempotencyKey => null;
    public DateTimeOffset UtcNow() => DateTimeOffset.UnixEpoch;
}
