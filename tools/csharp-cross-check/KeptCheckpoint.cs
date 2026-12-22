using System.Data.Common;
using EventSourcingCqrs.Domain.Abstractions;

namespace CrossChecks;

// A dispatch's checkpoint, which counts the events recorded as delivered.
internal sealed class KeptCheckpoint(long position) : ICheckpointStore
{
    private long _position = position;

    public long Position => Interlocked.Read(ref _position);

    public SemaphoreSlim Delivered { get; } = new(0);

    public Task<long> GetPositionAsync(string projectionName, CancellationToken ct) => Task.FromResult(Position);

    public Task AdvanceAsync(string projectionName, long position, CancellationToken ct)
    {
        Interlocked.Exchange(ref _position, position);
        Delivered.Release();
        return Task.CompletedTask;
    }

    public Task AdvanceFilteredAsync(string name, long position, CancellationToken ct)
    {
        Interlocked.Exchange(ref _position, position);
        return Task.CompletedTask;
    }

    public Task<long> GetPositionAsync(string projectionName, DbTransaction transaction, CancellationToken ct)
        => throw new NotSupportedException("The dispatch moves its checkpoint in no transaction.");

    public Task AdvanceAsync(string projectionName, long position, DbTransaction transaction, CancellationToken ct)
        => throw new NotSupportedException("The dispatch moves its checkpoint in no transaction.");
}
