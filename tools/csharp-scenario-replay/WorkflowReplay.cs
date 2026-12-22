using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using EventSourcingCqrs.Application;
using EventSourcingCqrs.Application.Context;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Domain.Billing;
using EventSourcingCqrs.Domain.Billing.Events;
using EventSourcingCqrs.Domain.Billing.ReadModels;
using EventSourcingCqrs.Domain.Fulfillment;
using EventSourcingCqrs.Domain.Fulfillment.Events;
using EventSourcingCqrs.Domain.Fulfillment.ReadModels;
using EventSourcingCqrs.Domain.Sales;
using EventSourcingCqrs.Domain.Sales.Events;
using EventSourcingCqrs.Infrastructure.EventStore.InMemory;
using EventSourcingCqrs.Infrastructure.Versioning;
using EventSourcingCqrs.ProcessManagers.OrderFulfillment;
using EventSourcingCqrs.ProcessManagers.Returns;

// Replays a workflow specification (specs/workflows/*.scenarios.json) against the C# process
// manager handlers. The given streams are written to the C# in-memory event store, the lookups
// answer from stubs, and the delivery runs through the real handler with the context the outbox
// dispatcher gives it. A recording bus answers each send from the scenario's outcomes, a recording
// delay queue keeps what is scheduled and cancelled, and a recording repository keeps each save.
// C# mints its ids with Guid.NewGuid, so the ids that appear in the effects and nowhere in the
// scenario are matched, in order of first appearance, to the scenario's minted ids.
internal sealed partial class WorkflowReplay(
    JsonSerializerOptions options,
    Func<JsonElement, IDomainEvent> decode,
    Func<Type, string> eventName)
{
    // The ids the Rust runner gives the delivered message, so a save's metadata reads the same.
    private static readonly Guid DeliveredEventId = Guid.Parse("0e7e0000-0000-4000-8000-000000000001");
    private static readonly Guid CorrelationId = Guid.Parse("0c0a0000-0000-4000-8000-000000000001");

    private readonly ProcessManagerEventTypeRegistry _pmEvents = PmRegistry();
    private readonly JsonSerializerOptions _options = options;
    private readonly Func<JsonElement, IDomainEvent> _decode = decode;
    private readonly Func<Type, string> _eventName = eventName;

    public Verdict Replay(string file, string processManager, JsonElement defaults, JsonElement scenario)
    {
        var name = scenario.GetProperty("name").GetString()!;
        var then = scenario.GetProperty("then");
        var expected = DescribeExpected(then);
        Verdict Unexplained(string actual, string reason)
            => new(file, name, Classification.Unexplained, expected, actual, reason);

        var when = scenario.GetProperty("when");
        var tenant = when.TryGetProperty("tenant", out var tenantText)
            ? TenantId.From(tenantText.GetGuid())
            : WellKnownTenants.Default;
        var occurred = (when.TryGetProperty("occurred_utc", out var at) ? at : defaults.GetProperty("occurred_utc"))
            .Deserialize<DateTime>(_options);
        var metadata = new EventMetadata(DeliveredEventId, CorrelationId, Guid.NewGuid(), Guid.NewGuid(),
            "csharp-scenario-replay", occurred, tenant);

        var world = new World(this, tenant, scenario);
        var seedFailure = world.Seed(scenario.TryGetProperty("given", out var given) ? given : default);
        if (seedFailure is not null)
            return Unexplained(seedFailure, "the given streams do not load into the C# store");

        string? error = null;
        try
        {
            world.Deliver(processManager, when, metadata).GetAwaiter().GetResult();
        }
        catch (CommandMappingException unmapped)
        {
            return Unexplained(unmapped.Message, "the delivery has no C# counterpart");
        }
        catch (Exception failure)
        {
            error = failure.Message;
        }

        var minted = scenario.TryGetProperty("minted", out var mintedIds)
            ? mintedIds.EnumerateArray().Select(id => id.GetGuid()).ToList()
            : [];
        var (actual, mintProblem) = world.Effects(scenario.GetRawText(), minted);
        var actualText = DescribeActual(actual, error);
        if (mintProblem is not null)
            return Unexplained(actualText, mintProblem);
        var mismatch = world.KeyProblem ?? Mismatch(then, actual, error);
        return mismatch is null
            ? new Verdict(file, name, Classification.Matched)
            : Unexplained(actualText, mismatch);
    }

    private static string? Mismatch(JsonElement then, IReadOnlyList<JsonObject> actual, string? error)
    {
        var expected = then.GetProperty("effects").EnumerateArray().ToList();
        for (var i = 0; i < Math.Max(expected.Count, actual.Count); i++)
        {
            if (i >= expected.Count)
                return $"C# makes effect {i + 1} ({Kind(actual[i])}) after the effects the specification lists";
            if (i >= actual.Count)
                return $"C# stops after {actual.Count} effects; the specification expects {Kind(expected[i])} next";
            var difference = EffectDifference(expected[i], JsonSerializer.SerializeToElement(actual[i]), i + 1);
            if (difference is not null)
                return difference;
        }
        var expectedError = then.TryGetProperty("error", out var failure)
            ? failure.GetProperty("message").GetString()
            : null;
        return (expectedError, error) switch
        {
            (null, null) => null,
            (null, _) => "C# fails where the specification expects success",
            (_, null) => "C# succeeds where the specification expects a failure",
            _ when expectedError != error => "C# fails with a different message",
            _ => null,
        };
    }

    private static string? EffectDifference(JsonElement expected, JsonElement actual, int position)
    {
        var expectedKind = Kind(expected);
        var actualKind = Kind(actual);
        if (expectedKind != actualKind)
            return $"effect {position}: C# makes a {actualKind} where the specification expects a {expectedKind}";
        var left = expected.GetProperty(expectedKind);
        var right = actual.GetProperty(actualKind);
        if (expectedKind == "save")
        {
            var expectedEvents = left.EnumerateArray().ToList();
            var actualEvents = right.EnumerateArray().ToList();
            if (expectedEvents.Count != actualEvents.Count)
                return $"effect {position}: C# saves {actualEvents.Count} events where the specification expects {expectedEvents.Count}";
            for (var j = 0; j < expectedEvents.Count; j++)
            {
                var type = expectedEvents[j].GetProperty("type").GetString();
                var actualType = actualEvents[j].GetProperty("type").GetString();
                if (type != actualType)
                    return $"effect {position}, event {j + 1}: C# saves {actualType} where the specification expects {type}";
                if (expectedEvents[j].TryGetProperty("version", out var version) && version.GetInt32() != 1)
                    return $"effect {position}, event {j + 1} ({type}): C# writes version 1";
                var difference = WireJson.Difference(expectedEvents[j].GetProperty("data"),
                    actualEvents[j].GetProperty("data"), "$");
                if (difference is not null)
                    return $"effect {position}, event {j + 1} ({type}) {difference}";
            }
            return null;
        }
        foreach (var member in left.EnumerateObject())
        {
            if (!right.TryGetProperty(member.Name, out var value))
                return $"effect {position} ({expectedKind}): C# has no {member.Name}";
            string? difference = member.Name switch
            {
                "data" => WireJson.Difference(member.Value, value, "$"),
                "fire_at" => SameInstant(member.Value, value)
                    ? null
                    : $"fire_at: expected {member.Value.GetString()}, C# schedules {value.GetString()}",
                _ => member.Value.GetString() == value.GetString()
                    ? null
                    : $"{member.Name}: expected {WireJson.Quote(member.Value.GetString()!)}, C# has {WireJson.Quote(value.GetString()!)}",
            };
            if (difference is not null)
                return $"effect {position} ({expectedKind} {Label(left)}) {difference}";
        }
        return null;
    }

    private static bool SameInstant(JsonElement expected, JsonElement actual)
        => DateTimeOffset.Parse(expected.GetString()!).UtcTicks == DateTimeOffset.Parse(actual.GetString()!).UtcTicks;

    private static string Kind(JsonElement effect) => effect.EnumerateObject().Single().Name;

    private static string Kind(JsonObject effect) => effect.Single().Key;

    private static string Label(JsonElement body)
        => body.TryGetProperty("command", out var command) ? command.GetString()! : body.GetProperty("step").GetString()!;

    private static string DescribeExpected(JsonElement then)
    {
        var lines = then.GetProperty("effects").EnumerateArray().Select(WireJson.Show).ToList();
        if (then.TryGetProperty("error", out var failure))
            lines.Add($"error {WireJson.Quote(failure.GetProperty("message").GetString()!)}");
        return lines.Count == 0 ? "no effects" : string.Join("\n             ", lines);
    }

    private static string DescribeActual(IReadOnlyList<JsonObject> effects, string? error)
    {
        var lines = effects.Select(effect => effect.ToJsonString(WireJson.DisplayOptions)).ToList();
        if (error is not null)
            lines.Add($"error {WireJson.Quote(error)}");
        return lines.Count == 0 ? "no effects" : string.Join("\n             ", lines);
    }

    private static ProcessManagerEventTypeRegistry PmRegistry()
    {
        var registry = new ProcessManagerEventTypeRegistry();
        IProcessManagerEventTypeProvider[] providers =
            [new OrderFulfillmentEventTypeProvider(), new ReturnEventTypeProvider()];
        foreach (var type in providers.SelectMany(provider => provider.GetEventTypes()))
            registry.Register(type);
        return registry;
    }

    [GeneratedRegex("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")]
    private static partial Regex Hyphenated();

    // One scenario's C# world: the store, the stubs, and what the handler did.
    private sealed class World
    {
        private readonly WorkflowReplay _replay;
        private readonly TenantId _tenant;
        private readonly InMemoryEventStore _store = new();
        private readonly AsyncLocalCommandContextAccessor _accessor = new();
        private readonly AsyncLocalCurrentTenantAccessor _tenantAccessor = new();
        private readonly StubLookups _lookups = new();
        private readonly List<JsonObject> _effects = [];
        private readonly Dictionary<string, Func<Exception>> _outcomes = new(StringComparer.Ordinal);

        public World(WorkflowReplay replay, TenantId tenant, JsonElement scenario)
        {
            _replay = replay;
            _tenant = tenant;
            if (!scenario.TryGetProperty("outcomes", out var outcomes))
                return;
            foreach (var outcome in outcomes.EnumerateArray())
            {
                var key = outcome.GetProperty("key").GetString()!;
                _outcomes[key] = Answer(outcome);
            }
        }

        // A rejection is the business refusing, a conflict the store refusing a stale write. A
        // failure is anything else the pipeline can throw, such as a database it cannot reach;
        // C# classifies none of those, so they escape whatever the handler was doing.
        private static Func<Exception> Answer(JsonElement outcome)
        {
            if (outcome.TryGetProperty("rejected", out var rejected))
                return () => new DomainException(rejected.GetString()!);
            if (outcome.TryGetProperty("failed", out var failed))
                return () => new InvalidOperationException(failed.GetString()!);
            return Conflict(outcome.GetProperty("conflict"));
        }

        // A schedule whose idempotency key is not {stream}:{step}, which the Rust port derives.
        public string? KeyProblem { get; private set; }

        private static Func<Exception> Conflict(JsonElement conflict)
        {
            var stream = StreamId.Parse(conflict.GetProperty("stream").GetString()!);
            var version = conflict.GetProperty("expected_version").GetInt32();
            return () => new ConcurrencyException(stream, version);
        }

        public string? Seed(JsonElement given)
        {
            if (given.ValueKind == JsonValueKind.Undefined)
                return null;
            if (given.TryGetProperty("lookups", out var lookups))
                _lookups.Load(lookups);
            if (!given.TryGetProperty("streams", out var streams))
                return null;
            foreach (var stream in streams.EnumerateArray())
            {
                var value = stream.GetProperty("stream").GetString()!;
                try
                {
                    var id = StreamId.Parse(value);
                    var events = stream.GetProperty("events").EnumerateArray().ToList();
                    if (value.StartsWith(StreamPrefixes.ProcessManagerPrefix, StringComparison.Ordinal))
                        SeedProcessManager(id, events);
                    else
                        SeedAggregate(id, events);
                }
                catch (Exception failure)
                {
                    return $"stream {value}: {failure.GetType().Name}: {failure.Message}";
                }
            }
            return null;
        }

        private void SeedAggregate(StreamId id, List<JsonElement> events)
        {
            var envelopes = events.Select((stored, index) =>
            {
                var payload = _replay._decode(stored);
                var meta = SeedMetadata();
                return new EventEnvelope(id, index + 1, meta.EventId, _replay._eventName(payload.GetType()),
                    stored.TryGetProperty("version", out var version) ? version.GetInt32() : 1,
                    payload, meta, meta.OccurredUtc, 0);
            }).ToList();
            _store.AppendAsync(id, 0, envelopes, CancellationToken.None).GetAwaiter().GetResult();
        }

        private void SeedProcessManager(StreamId id, List<JsonElement> events)
        {
            var envelopes = events.Select((stored, index) =>
            {
                var type = stored.GetProperty("type").GetString()!;
                var payload = (IProcessManagerEvent)(stored.GetProperty("data")
                    .Deserialize(_replay._pmEvents.TypeFor(type), _replay._options)
                    ?? throw new JsonException($"The {type} payload is null."));
                var meta = SeedMetadata();
                return new ProcessManagerEventEnvelope(id, index + 1, meta.EventId, type, 1, payload, meta,
                    meta.OccurredUtc, 0);
            }).ToList();
            _store.AppendProcessManagerEventsAsync(id, 0, envelopes, CancellationToken.None).GetAwaiter().GetResult();
        }

        private EventMetadata SeedMetadata() => new(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(),
            "csharp-scenario-replay", new DateTime(2026, 3, 1, 0, 0, 0, DateTimeKind.Utc), _tenant);

        public async Task Deliver(string processManager, JsonElement when, EventMetadata metadata)
        {
            var bus = new RecordingBus(this);
            var delayQueue = new RecordingDelayQueue(this);
            var shipments = Repository<Shipment>();
            var actor = processManager switch
            {
                "OrderFulfillment" => SystemActors.OrderFulfillment,
                "Return" => SystemActors.Return,
                _ => throw new CommandMappingException($"C# has no process manager named {processManager}."),
            };
            var previousContext = _accessor.Current;
            var previousTenant = _tenantAccessor.Current;
            _accessor.Current = new CausedCommandContext(metadata, actor, TimeProvider.System);
            _tenantAccessor.Current = metadata.Tenant;
            try
            {
                if (processManager == "Return")
                {
                    var pms = new RecordingRepository<ReturnProcessManager>(
                        new ProcessManagerRepository<ReturnProcessManager>(_store, _accessor, _tenantAccessor), this);
                    var handler = new ReturnProcessManagerHandler(bus, pms, shipments, _lookups, _lookups);
                    var returned = Event(when) as ShipmentReturned
                        ?? throw new CommandMappingException("The C# return process manager reacts only to ShipmentReturned.");
                    await handler.HandleAsync(new EventContext<ShipmentReturned>(returned, metadata, 1), CancellationToken.None);
                    return;
                }

                var fulfillment = new RecordingRepository<OrderFulfillmentProcessManager>(
                    new ProcessManagerRepository<OrderFulfillmentProcessManager>(_store, _accessor, _tenantAccessor), this);
                var payments = Repository<Payment>();
                var compensation = new OrderFulfillmentCompensation(bus, fulfillment, delayQueue);
                if (when.TryGetProperty("timeout", out var timeout))
                {
                    await Fire(timeout.GetString()!, when.GetProperty("data"), fulfillment, compensation, payments, shipments);
                    return;
                }
                var orchestrator = new OrderFulfillmentProcessManagerHandler(bus, fulfillment, Repository<Order>(),
                    shipments, _lookups, compensation, delayQueue, new PassThroughLock(), payments,
                    Repository<Inventory>());
                await (Event(when) switch
                {
                    OrderPlaced e => orchestrator.HandleAsync(new EventContext<OrderPlaced>(e, metadata, 1), CancellationToken.None),
                    OrderCancelled e => orchestrator.HandleAsync(new EventContext<OrderCancelled>(e, metadata, 1), CancellationToken.None),
                    PaymentAuthorized e => orchestrator.HandleAsync(new EventContext<PaymentAuthorized>(e, metadata, 1), CancellationToken.None),
                    ShipmentDispatched e => orchestrator.HandleAsync(new EventContext<ShipmentDispatched>(e, metadata, 1), CancellationToken.None),
                    ShipmentDelivered e => orchestrator.HandleAsync(new EventContext<ShipmentDelivered>(e, metadata, 1), CancellationToken.None),
                    var other => throw new CommandMappingException(
                        $"The C# order fulfillment process manager does not react to {other.GetType().Name}."),
                });
            }
            finally
            {
                _accessor.Current = previousContext;
                _tenantAccessor.Current = previousTenant;
            }
        }

        private Task Fire(string timeout, JsonElement data, IProcessManagerRepository<OrderFulfillmentProcessManager> pms,
            OrderFulfillmentCompensation compensation, EventStoreRepository<Payment> payments,
            EventStoreRepository<Shipment> shipments) => timeout switch
        {
            nameof(TimeoutAwaitingPaymentForOrder) => new TimeoutAwaitingPaymentForOrderHandler(
                    pms, compensation, _accessor, _tenantAccessor, payments)
                .HandleAsync(data.Deserialize<TimeoutAwaitingPaymentForOrder>(_replay._options)!, CancellationToken.None),
            nameof(TimeoutAwaitingDispatchForOrder) => new TimeoutAwaitingDispatchForOrderHandler(
                    pms, compensation, _accessor, _tenantAccessor, shipments)
                .HandleAsync(data.Deserialize<TimeoutAwaitingDispatchForOrder>(_replay._options)!, CancellationToken.None),
            _ => throw new CommandMappingException($"C# has no timeout named {timeout}."),
        };

        private IDomainEvent Event(JsonElement when)
            => when.TryGetProperty("event", out var type)
                ? _replay._decode(JsonSerializer.SerializeToElement(new
                {
                    type = type.GetString(),
                    data = when.GetProperty("data"),
                }))
                : throw new CommandMappingException("The delivery names no event.");

        private EventStoreRepository<T> Repository<T>() where T : AggregateRoot, new()
            => new(_store, _accessor, _tenantAccessor, new CurrentVersionsFromStore());

        public void RecordSend(ICommand command, string? key)
        {
            var body = new JsonObject
            {
                ["command"] = command.GetType().Name,
                ["key"] = key,
                ["data"] = JsonSerializer.SerializeToNode(command, command.GetType(), _replay._options),
            };
            _effects.Add(new JsonObject { ["send"] = body });
            if (key is not null && _outcomes.TryGetValue(key, out var outcome))
                throw outcome();
        }

        public void RecordSchedule(ICommand command, DateTimeOffset fireAt, StreamId stream, string step, string key)
        {
            if (key != $"{stream}:{step}" && KeyProblem is null)
                KeyProblem = $"C# schedules {command.GetType().Name} under key {key}, not {stream}:{step}";
            var body = new JsonObject
            {
                ["command"] = command.GetType().Name,
                ["stream"] = stream.Value,
                ["step"] = step,
                ["fire_at"] = fireAt.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.FFFFFFFZ"),
                ["data"] = JsonSerializer.SerializeToNode(command, command.GetType(), _replay._options),
            };
            _effects.Add(new JsonObject { ["schedule"] = body });
        }

        public void RecordCancel(StreamId stream, string step, string reason)
            => _effects.Add(new JsonObject
            {
                ["cancel"] = new JsonObject { ["stream"] = stream.Value, ["step"] = step, ["reason"] = reason },
            });

        public void RecordSave(IEnumerable<IProcessManagerEvent> events)
        {
            var saved = new JsonArray();
            foreach (var @event in events)
            {
                saved.Add(new JsonObject
                {
                    ["type"] = _replay._pmEvents.NameFor(@event.GetType()),
                    ["data"] = JsonSerializer.SerializeToNode(@event, @event.GetType(), _replay._options),
                });
            }
            _effects.Add(new JsonObject { ["save"] = saved });
        }

        // The recorded effects with C#'s minted ids replaced by the scenario's. An id C# minted is
        // one that appears in an effect and nowhere in the scenario.
        public (IReadOnlyList<JsonObject> Effects, string? Problem) Effects(string scenarioText, IReadOnlyList<Guid> minted)
        {
            var text = new JsonArray(_effects.Select(effect => (JsonNode)effect.DeepClone()).ToArray()).ToJsonString();
            var mintedByCSharp = Hyphenated().Matches(text).Select(match => match.Value).Distinct()
                .Where(id => !scenarioText.Contains(id, StringComparison.Ordinal)
                    && !scenarioText.Contains(id.Replace("-", "", StringComparison.Ordinal), StringComparison.Ordinal))
                .ToList();
            string? problem = null;
            if (mintedByCSharp.Count != minted.Count)
                problem = $"C# mints {mintedByCSharp.Count} id(s) that reach its effects, the scenario mints {minted.Count}";
            foreach (var (fromCSharp, fromScenario) in mintedByCSharp.Zip(minted))
            {
                text = text.Replace(fromCSharp, fromScenario.ToString(), StringComparison.Ordinal)
                    .Replace(fromCSharp.Replace("-", "", StringComparison.Ordinal), fromScenario.ToString("N"),
                        StringComparison.Ordinal);
            }
            var effects = JsonNode.Parse(text)!.AsArray().Select(node => node!.AsObject()).ToList();
            return (effects, problem);
        }

        private sealed class RecordingBus(World world) : ICausedCommandBus
        {
            public Task SendAsync(ICommand command, EventMetadata causingEventMetadata, SystemActor actor,
                string? idempotencyKey, CancellationToken ct)
            {
                world.RecordSend(command, idempotencyKey);
                return Task.CompletedTask;
            }
        }

        private sealed class RecordingDelayQueue(World world) : IDelayQueue
        {
            public Task ScheduleAsync(ICommand command, DateTimeOffset fireAtUtc, StreamId scheduledByStream,
                string scheduledByStep, EventMetadata causingEventMetadata, SystemActor actor, string idempotencyKey,
                CancellationToken ct)
            {
                world.RecordSchedule(command, fireAtUtc, scheduledByStream, scheduledByStep, idempotencyKey);
                return Task.CompletedTask;
            }

            public Task<bool> CancelAsync(StreamId scheduledByStream, string scheduledByStep, string cancellationReason,
                CancellationToken ct)
            {
                world.RecordCancel(scheduledByStream, scheduledByStep, cancellationReason);
                return Task.FromResult(true);
            }
        }

        private sealed class RecordingRepository<TPm>(IProcessManagerRepository<TPm> inner, World world)
            : IProcessManagerRepository<TPm> where TPm : ProcessManager
        {
            public Task<TPm?> LoadAsync(StreamId stream, Func<StreamId, TPm> factory, CancellationToken ct)
                => inner.LoadAsync(stream, factory, ct);

            public Task<TPm> LoadOrNewAsync(StreamId stream, Func<StreamId, TPm> factory, CancellationToken ct)
                => inner.LoadOrNewAsync(stream, factory, ct);

            public async Task SaveAsync(TPm pm, CancellationToken ct)
            {
                var events = pm.GetUncommittedEvents().ToList();
                await inner.SaveAsync(pm, ct);
                if (events.Count > 0)
                    world.RecordSave(events);
            }
        }
    }

    private sealed class PassThroughLock : IWorkflowLock
    {
        public Task RunAsync(TenantId tenant, Guid orderId, Func<Task> action, CancellationToken ct) => action();
    }

    private sealed class CurrentVersionsFromStore : ICurrentEventSchemaVersions
    {
        public int CurrentVersionFor(string storageName) => 1;
    }

    private sealed class StubLookups : ISkuToInventoryIdStore, IOrderIdToPaymentIdStore
    {
        private readonly Dictionary<string, Guid> _inventories = new(StringComparer.Ordinal);
        private readonly Dictionary<Guid, Guid> _payments = [];

        public void Load(JsonElement lookups)
        {
            foreach (var table in lookups.EnumerateObject())
            {
                foreach (var entry in table.Value.EnumerateObject())
                {
                    switch (table.Name)
                    {
                        case "sku_to_inventory_id":
                            _inventories[entry.Name] = entry.Value.GetGuid();
                            break;
                        case "order_id_to_payment_id":
                            _payments[Guid.Parse(entry.Name)] = entry.Value.GetGuid();
                            break;
                        default:
                            throw new CommandMappingException($"C# has no lookup named {table.Name}.");
                    }
                }
            }
        }

        public Task<Guid?> GetInventoryIdAsync(string sku, CancellationToken ct)
            => Task.FromResult(_inventories.TryGetValue(sku, out var id) ? id : (Guid?)null);

        public Task<Guid?> GetPaymentIdAsync(Guid orderId, CancellationToken ct)
            => Task.FromResult(_payments.TryGetValue(orderId, out var id) ? id : (Guid?)null);

        Task<ISkuToInventoryIdUnitOfWork> ISkuToInventoryIdStore.BeginAsync(CancellationToken ct)
            => throw new UnreachableException("The replay never writes a lookup.");

        Task<IOrderIdToPaymentIdUnitOfWork> IOrderIdToPaymentIdStore.BeginAsync(CancellationToken ct)
            => throw new UnreachableException("The replay never writes a lookup.");

        Task ISkuToInventoryIdStore.TruncateAsync(CancellationToken ct)
            => throw new UnreachableException("The replay never writes a lookup.");

        Task IOrderIdToPaymentIdStore.TruncateAsync(CancellationToken ct)
            => throw new UnreachableException("The replay never writes a lookup.");
    }
}
