namespace CrossChecks;

// What the SQL Server peer alone answers in, member for member as
// crates/platform/event-store-sqlserver/examples/sqlserver_peer.rs declares it.
internal sealed record PeerCommand(
    DateTime FireAt, string CommandType, string Payload, Guid CorrelationId, Guid CausationId,
    Guid ActorId, string ServiceName, string IdempotencyKey, string ScheduledBy, string Step,
    Guid Tenant);

internal sealed record PeerCancel(string ScheduledBy, string Step, string Reason);

internal sealed record PeerClaim(Guid Tenant, string IdempotencyKey, string Fingerprint, string? CommandType);

internal sealed record PeerClaimed(string? Fingerprint, bool Completed, bool? Recorded);
