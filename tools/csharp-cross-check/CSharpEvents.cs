using System.Text.Json;
using EventSourcingCqrs.Domain.Abstractions;
using EventSourcingCqrs.Infrastructure.Versioning;

namespace CrossChecks;

// C#'s event store as a check drives it: events go in and come out as the records the Rust peers
// speak in, every JSON document as the text C#'s own serializer gives.
internal sealed class CSharpEvents(
    IEventStore store, JsonSerializerOptions json, EventUpcasterPipeline schemas,
    ProcessManagerEventTypeRegistry workflowTypes)
{
    public JsonSerializerOptions Json => json;

    // C# writes a new event in its current shape alone.
    public bool IsCurrent(Fixture fixture)
        => fixture.Workflow || fixture.EventVersion == schemas.CurrentVersionFor(fixture.EventType);

    public int CurrentVersionFor(string eventType) => schemas.CurrentVersionFor(eventType);

    // Appends events of one stream in one call.
    public Task AppendAsync(params PeerEvent[] written)
    {
        var stream = StreamId.Parse(written[0].StreamId);
        var expected = written[0].StreamVersion - 1;
        return IsWorkflow(written[0].StreamId)
            ? store.AppendProcessManagerEventsAsync(
                stream, expected, written.Select(item => new ProcessManagerEventEnvelope(
                    stream, item.StreamVersion, item.EventId, item.EventType, item.EventVersion,
                    (IProcessManagerEvent)Read(item, workflowTypes.TypeFor(item.EventType)), Metadata(item),
                    item.OccurredUtc, 0)).ToList(), CancellationToken.None)
            : store.AppendAsync(
                stream, expected, written.Select(item => new EventEnvelope(
                    stream, item.StreamVersion, item.EventId, item.EventType, item.EventVersion,
                    (IDomainEvent)Read(item, schemas.ResolveType(item.EventType, item.EventVersion)), Metadata(item),
                    item.OccurredUtc, 0)).ToList(), CancellationToken.None);
    }

    public async Task<List<PeerEvent>> ReadAsync(string stream)
    {
        var id = StreamId.Parse(stream);
        if (!IsWorkflow(stream))
            return (await store.ReadStreamAsync(id)).Select(Peer).ToList();
        return (await store.ReadProcessManagerStreamAsync(id)).Select(envelope => new PeerEvent(
            envelope.GlobalPosition, envelope.StreamId.Value, envelope.StreamVersion, envelope.EventId,
            envelope.EventType, envelope.EventVersion, Text(envelope.Payload), Text(envelope.Metadata),
            envelope.OccurredUtc)).ToList();
    }

    public async Task<List<PeerEvent>> ReadLogAsync(long after)
    {
        var log = new List<PeerEvent>();
        await foreach (var envelope in store.ReadAllAsync(after))
            log.Add(Peer(envelope));
        return log;
    }

    // The text C# writes a value as, by the type it has rather than the one it is held as.
    public string Text(object value) => JsonSerializer.Serialize(value, value.GetType(), json);

    private PeerEvent Peer(EventEnvelope envelope) => new(
        envelope.GlobalPosition, envelope.StreamId.Value, envelope.StreamVersion, envelope.EventId,
        envelope.EventType, envelope.EventVersion, Text(envelope.Payload), Text(envelope.Metadata),
        envelope.OccurredUtc);

    private object Read(PeerEvent written, Type type) => JsonSerializer.Deserialize(written.Payload, type, json)!;

    private EventMetadata Metadata(PeerEvent written) => JsonSerializer.Deserialize<EventMetadata>(written.Metadata, json)!;

    private static bool IsWorkflow(string stream)
        => stream.StartsWith(StreamPrefixes.ProcessManagerPrefix, StringComparison.Ordinal);
}
