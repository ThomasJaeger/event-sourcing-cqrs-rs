using System.Diagnostics;
using System.Text.Json;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Domain.Access;
using EventSourcingCqrs.Domain.Billing;
using EventSourcingCqrs.Domain.Fulfillment;
using EventSourcingCqrs.Domain.Sales;
using EventSourcingCqrs.Domain.Sales.Events;
using EventSourcingCqrs.Domain.SharedKernel;
using EventSourcingCqrs.Infrastructure.Versioning;

// Replays every specs/**/*.scenarios.json against C#. An aggregate's command calls the aggregate
// method its C# handler calls once the stream is loaded. No handler, container or store runs, so the
// one rule C# keeps in its event store is classified apart instead of failing. A workflow file runs
// through the C# process-manager handlers instead (WorkflowReplay.cs), a read-model file through the
// C# projection and its PostgreSQL store (ReadModelReplay.cs), which starts a container, and a report
// file through the reads C#'s Workers --status makes (StatusReplay.cs), in the same container.
if (args.Length != 1)
{
    Console.Error.WriteLine("usage: dotnet run -- <path-to-specs-dir>");
    return 2;
}

var specsDirectory = Path.GetFullPath(args[0]);
string[] files = Directory.Exists(specsDirectory)
    ? Directory.GetFiles(specsDirectory, "*.scenarios.json", SearchOption.AllDirectories)
    : [];
Array.Sort(files, StringComparer.Ordinal);
if (files.Length == 0)
{
    Console.Error.WriteLine($"No *.scenarios.json files under {specsDirectory}");
    return 2;
}

// The store's reader defaults a member a payload lacks, so a misspelled field in a specification
// would replay as zero or null and hide the typo. Here every member a C# event or value is
// constructed from must be present, as the Rust decoder requires. Writing is unaffected.
var options = new JsonSerializerOptions(EventStoreJsonOptions.Create())
{
    RespectRequiredConstructorParameters = true,
};
var registry = new EventTypeRegistry();
IEventTypeProvider[] providers =
[
    new SalesEventTypeProvider(),
    new FulfillmentEventTypeProvider(),
    new BillingEventTypeProvider(),
    new AccessEventTypeProvider(),
];
foreach (var eventType in providers.SelectMany(provider => provider.GetEventTypes()))
{
    registry.Register(eventType);
}
var upcasters = new EventUpcasterPipeline(registry, [new OrderDraftedV1ToV2()]);

// C# has no aggregate rule against creating twice. Each creation handler skips the load, appends at
// expected version 0, and the event store refuses a stream that already has history.
const string StoreRefusal = "the factory accepts it, then the event store refuses the append at expected version 0";
var storeEnforcedCodes = new Dictionary<string, string>(StringComparer.Ordinal)
{
    ["DraftOrder"] = "already_drafted",
    ["CreateInventory"] = "already_created",
    ["ScheduleShipment"] = "already_scheduled",
    ["AuthorizePayment"] = "already_authorized",
};

var workflows = new WorkflowReplay(options, Decode, registry.NameFor);
await using var readModels = new ReadModelReplay(options, upcasters);
var reports = new StatusReplay(readModels.DatabaseAsync);
var verdicts = new List<Verdict>();
foreach (var file in files)
{
    var relativePath = Path.GetRelativePath(specsDirectory, file);
    using var document = JsonDocument.Parse(File.ReadAllBytes(file));
    var specification = document.RootElement;
    var defaults = specification.GetProperty("defaults");
    if (specification.TryGetProperty("process_manager", out var processManager))
    {
        foreach (var scenario in specification.GetProperty("scenarios").EnumerateArray())
            verdicts.Add(workflows.Replay(relativePath, processManager.GetString()!, defaults, scenario));
        continue;
    }
    if (specification.TryGetProperty("read_model", out var readModel))
    {
        foreach (var scenario in specification.GetProperty("scenarios").EnumerateArray())
            verdicts.Add(await readModels.ReplayAsync(relativePath, readModel.GetString()!, defaults, scenario));
        continue;
    }
    if (specification.TryGetProperty("report", out var report))
    {
        foreach (var scenario in specification.GetProperty("scenarios").EnumerateArray())
            verdicts.Add(await reports.ReplayAsync(relativePath, report.GetString()!, defaults, scenario));
        continue;
    }
    var aggregate = specification.GetProperty("aggregate").GetString();
    foreach (var scenario in specification.GetProperty("scenarios").EnumerateArray())
    {
        verdicts.Add(Replay(relativePath, aggregate, defaults, scenario));
    }
}

foreach (var verdict in verdicts.Where(verdict => verdict.Classification == Classification.Unexplained))
{
    Console.WriteLine($"UNEXPLAINED  {verdict.File}");
    Console.WriteLine($"  scenario:  {verdict.Scenario}");
    Console.WriteLine($"  expected:  {verdict.Expected}");
    Console.WriteLine($"  actual:    {verdict.Actual}");
    Console.WriteLine($"  mismatch:  {verdict.Reason}");
    Console.WriteLine();
}
foreach (var verdict in verdicts.Where(verdict => verdict.Classification == Classification.Explained))
{
    Console.WriteLine($"explained    {verdict.File}");
    Console.WriteLine($"  scenario:  {verdict.Scenario}");
    Console.WriteLine($"  reason:    {verdict.Reason}");
    Console.WriteLine();
}

Console.WriteLine($"{"file",-52} {"run",5} {"matched",8} {"explained",10} {"unexplained",12}");
foreach (var file in files.Select(file => Path.GetRelativePath(specsDirectory, file)))
{
    PrintSummary(file, [.. verdicts.Where(verdict => verdict.File == file)]);
}
PrintSummary("total", verdicts);
return verdicts.Any(verdict => verdict.Classification == Classification.Unexplained) ? 1 : 0;

Verdict Replay(string file, string? aggregate, JsonElement defaults, JsonElement scenario)
{
    var name = scenario.GetProperty("name").GetString()!;
    var then = scenario.GetProperty("then");
    var expected = DescribeExpected(then);
    var state = NewAggregate(aggregate);
    if (state is null)
        return Unexplained($"C# has no aggregate named {aggregate}", "the file names an aggregate C# does not have");
    var replayFailure = Rehydrate(state, scenario.GetProperty("given"));
    if (replayFailure is not null)
        return Unexplained(replayFailure, "the history does not replay against the C# event shapes");

    var command = new ScenarioCommand(scenario.GetProperty("when"), defaults, options);
    var outcome = Execute(state, command);
    var storeEnforcedCode = state.Version > 0 ? storeEnforcedCodes.GetValueOrDefault(command.Name) : null;
    if (storeEnforcedCode is not null && outcome is Recorded)
        outcome = new Failed(StoreRefusal);

    var mismatch = Mismatch(then, outcome);
    if (mismatch is null)
        return new Verdict(file, name, Classification.Matched);
    if (storeEnforcedCode is not null && ExpectedCode(then) == storeEnforcedCode)
        return new Verdict(file, name, Classification.Explained, Reason: outcome is Rejected
            ? $"store-enforced in C#, but the C# factory rejects it first: {DescribeActual(outcome)}"
            : $"store-enforced in C#: {StoreRefusal}");
    return Unexplained(DescribeActual(outcome), mismatch);

    Verdict Unexplained(string actual, string reason)
        => new(file, name, Classification.Unexplained, expected, actual, reason);
}

string? Rehydrate(AggregateRoot state, JsonElement given)
{
    var index = 0;
    foreach (var stored in given.EnumerateArray())
    {
        try
        {
            state.ApplyHistoric(Decode(stored));
        }
        catch (Exception failure)
        {
            return $"given[{index}] fails: {failure.GetType().Name}: {failure.Message}";
        }
        index++;
    }
    return null;
}

// Pattern from Chapter 11: upcasting. A stored event without a version is at its current version; an
// older one deserializes as the shape it was written in and goes through the C# read path's chain.
IDomainEvent Decode(JsonElement stored)
{
    var type = stored.GetProperty("type").GetString()!;
    var version = stored.TryGetProperty("version", out var written)
        ? written.GetInt32()
        : upcasters.CurrentVersionFor(type);
    var payload = stored.GetProperty("data").Deserialize(upcasters.ResolveType(type, version), options)
        ?? throw new JsonException($"The {type} payload is null.");
    return upcasters.Upcast(type, version, payload);
}

Outcome Execute(AggregateRoot state, ScenarioCommand command)
{
    try
    {
        var raised = Dispatch(state, command).DequeueUncommittedEvents();
        return new Recorded([.. raised.Select(ToWire)]);
    }
    catch (DomainException rejection)
    {
        return new Rejected(rejection.Message);
    }
    catch (CommandMappingException unmapped)
    {
        return new Failed(unmapped.Message);
    }
    catch (Exception failure)
    {
        // Only a DomainException is a rejection. Anything else escaped the domain's contract and is
        // reported as it was thrown.
        return new Failed($"C# threw {failure.GetType().Name}: {failure.Message}");
    }
}

WireEvent ToWire(IDomainEvent raised)
{
    var type = registry.NameFor(raised.GetType());
    return new WireEvent(
        type,
        upcasters.CurrentVersionFor(type),
        JsonSerializer.SerializeToElement(raised, raised.GetType(), options));
}

static AggregateRoot? NewAggregate(string? name) => name switch
{
    nameof(Order) => new Order(),
    nameof(Inventory) => new Inventory(),
    nameof(Shipment) => new Shipment(),
    nameof(Payment) => new Payment(),
    nameof(UserRoles) => new UserRoles(),
    _ => null,
};

// The aggregate call each C# handler in src/Application/Commands makes, with the same arguments.
// Creation commands go to the static factory and never see the history, as in their handlers. Access
// has no command records in C#: AssignRole opens the stream through UserRoles.Create when there is
// no history and calls Assign when there is, as the bootstrap administrator service does.
static AggregateRoot Dispatch(AggregateRoot state, ScenarioCommand c) => (state, c.Name) switch
{
    (Order, "DraftOrder") => Order.Draft(c.Get<Guid>("order_id"), c.Get<Guid>("customer_id"), c.Now, c.Source),
    (Order order, "AddOrderLine") => Run(order, () => order.AddLine(
        c.Get<Guid>("line_id"), c.Get<string>("sku"), c.Get<int>("quantity"), c.Get<Money>("unit_price"), c.Now)),
    (Order order, "RemoveOrderLine") => Run(order, () => order.RemoveLine(c.Get<Guid>("line_id"), c.Now)),
    (Order order, "SetOrderShippingAddress") => Run(order, () => order.SetShippingAddress(
        c.Get<Address>("shipping_address"), c.Now)),
    (Order order, "PlaceOrder") => Run(order, () => order.Place(c.Now)),
    (Order order, "CancelOrder") => Run(order, () => order.Cancel(
        c.Get<string>("reason"), c.Get<Guid>("issued_by_user_id"), c.Now)),
    (Order order, "ShipOrder") => Run(order, () => order.Ship(
        c.Get<string>("carrier"), c.Get<string>("tracking_number"), c.Now)),
    (Order order, "MarkOrderCompleted") => Run(order, () => order.Complete(c.Now)),

    (Inventory, "CreateInventory") => Inventory.Create(c.Get<Guid>("inventory_id"), c.Get<string>("sku"), c.Now),
    (Inventory inventory, "AdjustInventory") => Run(inventory, () => inventory.Adjust(
        c.Get<int>("quantity_delta"), c.Get<string>("reason"), c.Now)),
    (Inventory inventory, "ReserveInventory") => Run(inventory, () => inventory.Reserve(
        c.Get<Guid>("order_id"), c.Get<Guid>("line_id"), c.Get<int>("quantity"), c.Now)),
    (Inventory inventory, "ReleaseInventory") => Run(inventory, () => inventory.Release(
        c.Get<Guid>("line_id"), c.Get<string>("reason"), c.Now)),

    (Shipment, "ScheduleShipment") => Shipment.Schedule(
        c.Get<Guid>("shipment_id"), c.Get<Guid>("order_id"), c.Get<Address>("destination"),
        c.Get<List<ShipmentLine>>("lines"), c.Now),
    (Shipment shipment, "DispatchShipment") => Run(shipment, () => shipment.Dispatch(
        c.Get<string>("carrier_reference"), c.Now)),
    (Shipment shipment, "DeliverShipment") => Run(shipment, () => shipment.Deliver(c.Now)),
    (Shipment shipment, "ReturnShipment") => Run(shipment, () => shipment.Return(c.Get<string>("reason"), c.Now)),

    (Payment, "AuthorizePayment") => Payment.Authorize(
        c.Get<Guid>("payment_id"), c.Get<Guid>("order_id"), c.Get<Money>("amount"),
        c.Get<string>("payment_method_reference"), c.Now),
    (Payment payment, "CapturePayment") => Run(payment, () => payment.Capture(c.Now)),
    (Payment payment, "RefundPayment") => Run(payment, () => payment.Refund(c.Get<string>("reason"), c.Now)),
    (Payment payment, "VoidPayment") => Run(payment, () => payment.Void(c.Get<string>("reason"), c.Now)),

    (UserRoles { Version: 0 }, "AssignRole") => UserRoles.Create(c.Get<Guid>("user_id"), c.Get<Role>("role")),
    (UserRoles roles, "AssignRole") => Run(roles, () => roles.Assign(c.Get<Role>("role"))),
    (UserRoles roles, "RevokeRole") => Run(roles, () => roles.Revoke(c.Get<Role>("role"))),

    _ => throw new CommandMappingException($"C# {state.GetType().Name} has no command named {c.Name}."),
};

static AggregateRoot Run(AggregateRoot aggregate, Action command)
{
    command();
    return aggregate;
}

static string? Mismatch(JsonElement then, Outcome actual)
{
    if (then.TryGetProperty("rejected", out var rejected))
    {
        if (actual is not Rejected rejection)
            return "C# does not reject the command";
        return rejected.TryGetProperty("message", out var message) && message.GetString() != rejection.Message
            ? "C# rejects it with a different message"
            : null;
    }
    if (actual is not Recorded recorded)
        return "C# does not record the events";
    var expected = then.GetProperty("events").EnumerateArray().ToList();
    if (expected.Count != recorded.Events.Count)
        return $"C# records {recorded.Events.Count} events where the specification expects {expected.Count}";
    for (var i = 0; i < expected.Count; i++)
    {
        var type = expected[i].GetProperty("type").GetString();
        var wire = recorded.Events[i];
        if (type != wire.Type)
            return $"event {i + 1}: C# records {wire.Type} where the specification expects {type}";
        if (expected[i].TryGetProperty("version", out var version) && version.GetInt32() != wire.Version)
            return $"event {i + 1} ({type}): C# writes version {wire.Version}, the specification expects {version}";
        var difference = WireJson.Difference(expected[i].GetProperty("data"), wire.Data, "$");
        if (difference is not null)
            return $"event {i + 1} ({type}) {difference}";
    }
    return null;
}

static string? ExpectedCode(JsonElement then)
    => then.TryGetProperty("rejected", out var rejected) ? rejected.GetProperty("code").GetString() : null;

static string DescribeExpected(JsonElement then)
{
    if (then.TryGetProperty("rejected", out var rejected))
    {
        var code = rejected.GetProperty("code").GetString();
        return rejected.TryGetProperty("message", out var message)
            ? $"rejected ({code}) {WireJson.Quote(message.GetString()!)}"
            : $"rejected ({code}) with any message";
    }
    return DescribeEvents(then.GetProperty("events").EnumerateArray()
        .Select(expected => (expected.GetProperty("type").GetString()!, expected.GetProperty("data"))));
}

static string DescribeActual(Outcome outcome) => outcome switch
{
    Recorded recorded => DescribeEvents(recorded.Events.Select(wire => (wire.Type, wire.Data))),
    Rejected rejected => $"rejected {WireJson.Quote(rejected.Message)}",
    Failed failed => failed.Description,
    _ => throw new UnreachableException($"Unknown outcome {outcome.GetType().Name}."),
};

static string DescribeEvents(IEnumerable<(string Type, JsonElement Data)> events)
{
    var lines = events.Select(wire => $"{wire.Type} {WireJson.Show(wire.Data)}").ToList();
    return lines.Count == 0 ? "no events" : string.Join("\n             ", lines);
}

void PrintSummary(string label, IReadOnlyCollection<Verdict> rows)
{
    Console.WriteLine($"{label,-52} {rows.Count,5} {Count(Classification.Matched),8} "
        + $"{Count(Classification.Explained),10} {Count(Classification.Unexplained),12}");

    int Count(Classification classification) => rows.Count(row => row.Classification == classification);
}

// The command a scenario sends. Each field is read as the type the C# call takes, with the settings
// the history decodes with, so a Money or an Address in a command reads like one in an event.
internal sealed class ScenarioCommand(JsonElement when, JsonElement defaults, JsonSerializerOptions options)
{
    public string Name { get; } = when.GetProperty("command").GetString()!;

    // Decisions stamp the instant their context gives them, so the scenario's now plays the part of
    // the handler's UtcNow().
    public DateTime Now => Setting("now").Deserialize<DateTime>(options);

    public string Source => Setting("source").Deserialize<string>(options)!;

    // A field the C# call needs and the scenario lacks is a mapping failure, never a default value.
    public T Get<T>(string field)
        => when.GetProperty("data").TryGetProperty(field, out var value)
            ? value.Deserialize<T>(options)!
            : throw new CommandMappingException($"{Name} carries no {field}, which the C# call needs.");

    private JsonElement Setting(string name)
        => when.TryGetProperty(name, out var value) ? value : defaults.GetProperty(name);
}

// The specification names a command or a command field that has no counterpart in C#.
internal sealed class CommandMappingException(string message) : Exception(message);

internal abstract record Outcome;

internal sealed record Recorded(IReadOnlyList<WireEvent> Events) : Outcome;

internal sealed record Rejected(string Message) : Outcome;

internal sealed record Failed(string Description) : Outcome;

internal sealed record WireEvent(string Type, int Version, JsonElement Data);

internal enum Classification
{
    Matched,
    Explained,
    Unexplained,
}

internal sealed record Verdict(
    string File,
    string Scenario,
    Classification Classification,
    string Expected = "",
    string Actual = "",
    string Reason = "");
