using System;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Node.Services.ClusterEventLog;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks replay isolation, retention boundaries and explicit gaps.</summary>
public sealed class ClusterEventLogTests
{
    /// <summary>A slow reader expires independently while another can replay from the last retained boundary.</summary>
    [Test]
    public async Task ReplaysOnlyRetainedEntries()
    {
        var log = new ClusterEventLog(Guid.NewGuid(), Guid.NewGuid(), TimeProvider.System);
        var initial = log.Capture();
        _ = await Assert.That(log.ReadNext(initial, out _)).IsEqualTo(ClusterEventLog.ReadStatus.CaughtUp);
        for (ulong revision = 1; revision <= Capacity; revision++)
            log.Publish(new ClusterObservation(EventKind.CatalogChanged, revision));

        _ = await Assert.That(log.ReadNext(initial, out var first)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
        _ = await Assert.That(first!.Observation.CatalogRevision).IsEqualTo(1UL);
        _ = await Assert.That(log.ReadNext(initial, out var duplicate)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
        _ = await Assert.That(duplicate).IsEqualTo(first);
        log.Publish(new ClusterObservation(EventKind.PolicyChanged, Capacity + 1));
        _ = await Assert.That(log.ReadNext(initial, out var missing)).IsEqualTo(ClusterEventLog.ReadStatus.ResyncRequired);
        _ = await Assert.That(missing).IsNull();

        var cursor = first.Cursor;
        for (ulong revision = 2; revision <= Capacity + 1; revision++)
        {
            _ = await Assert.That(log.ReadNext(cursor, out var next)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
            _ = await Assert.That(next!.Observation.CatalogRevision).IsEqualTo(revision);
            cursor = next.Cursor;
        }

        _ = await Assert.That(cursor).IsEqualTo(log.Capture());
        _ = await Assert.That(log.ReadNext(cursor, out _)).IsEqualTo(ClusterEventLog.ReadStatus.CaughtUp);
        log.Publish(new ClusterObservation(EventKind.ResyncRequired, null));
        _ = await Assert.That(log.ReadNext(cursor, out _)).IsEqualTo(ClusterEventLog.ReadStatus.ResyncRequired);
    }

    /// <summary>A cursor cannot move to another process, cluster or volume, or skip ahead.</summary>
    [Test]
    public async Task RejectsForeignAndModifiedCursors()
    {
        var log = new ClusterEventLog(Guid.NewGuid(), Guid.NewGuid(), TimeProvider.System);
        var cursor = log.Capture();
        foreach (var other in new[]
        {
            new ClusterEventLog(log.ClusterId, log.Incarnation, TimeProvider.System),
            new ClusterEventLog(Guid.NewGuid(), log.Incarnation, TimeProvider.System),
            new ClusterEventLog(log.ClusterId, Guid.NewGuid(), TimeProvider.System),
        })
            _ = await Assert.That(other.ReadNext(cursor, out _)).IsEqualTo(ClusterEventLog.ReadStatus.ResyncRequired);

        _ = await Assert.That(log.ReadNext(cursor[..^1], out _)).IsEqualTo(ClusterEventLog.ReadStatus.InvalidCursor);
        var bytes = Base64Url.DecodeFromChars(cursor);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(49), ulong.MaxValue);
        _ = await Assert.That(log.ReadNext(Base64Url.EncodeToString(bytes), out _)).IsEqualTo(ClusterEventLog.ReadStatus.InvalidCursor);
    }

    /// <summary>A publication before or after waiter registration wakes every reader at that cursor.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(5000)]
    public async Task WakesReadersWithoutLosingAPublication(CancellationToken token)
    {
        var log = new ClusterEventLog(Guid.NewGuid(), Guid.NewGuid(), TimeProvider.System);
        var cursor = log.Capture();
        var first = log.WaitForChangeAsync(cursor, token);
        var second = log.WaitForChangeAsync(cursor, token);
        _ = await Assert.That(first.IsCompleted).IsFalse();
        _ = await Assert.That(second.IsCompleted).IsFalse();
        log.Publish(new ClusterObservation(EventKind.CatalogChanged, 1));
        await Task.WhenAll(first, second, log.WaitForChangeAsync(cursor, token));
        _ = await Assert.That(log.ReadNext(cursor, out var item)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
        _ = await Assert.That(item!.Observation.CatalogRevision).IsEqualTo(1UL);
    }

    internal static async Task AssertProgressAsync(CatalogCheckpoint state, Guid operation)
    {
        var log = new ClusterEventLog(Guid.NewGuid(), Guid.NewGuid(), TimeProvider.System);
        var cursor = log.Capture();
        ClusterCatalogEvents.Publish(log, state.Revision - 1, state);
        var matches = 0;
        while (log.ReadNext(cursor, out var item) == ClusterEventLog.ReadStatus.Available)
        {
            var observation = item!.Observation;
            if (observation.Kind == EventKind.OperationProgress && observation.OperationId == operation && observation.CatalogRevision == state.Revision)
                matches++;

            cursor = item.Cursor;
        }

        _ = await Assert.That(matches).IsEqualTo(1);
    }

    internal static async Task VerifyPublicationAsync(CatalogCheckpoint committed, CatalogCheckpoint published, EventKind kind)
    {
        var log = new ClusterEventLog(committed.ClusterId, Guid.NewGuid(), TimeProvider.System);
        var cursor = log.Capture();
        ClusterCatalogEvents.Publish(log, committed.Revision - 1, committed);
        while (log.ReadNext(cursor, out var item) == ClusterEventLog.ReadStatus.Available)
        {
            _ = await Assert.That(item!.Observation.Kind).IsNotEqualTo(kind);
            cursor = item.Cursor;
        }

        ClusterCatalogEvents.Publish(log, committed.Revision, published);
        _ = await Assert.That(log.ReadNext(cursor, out var catalog)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
        _ = await Assert.That(catalog!.Observation.Kind).IsEqualTo(EventKind.CatalogChanged);
        _ = await Assert.That(log.ReadNext(catalog.Cursor, out var change)).IsEqualTo(ClusterEventLog.ReadStatus.Available);
        _ = await Assert.That(change!.Observation.Kind).IsEqualTo(kind);
        _ = await Assert.That(change.Observation.CatalogRevision).IsEqualTo(published.Revision);
        _ = await Assert.That(change.Observation.RangeId).IsEqualTo(published.Ranges!.Routes[0].Id);
    }
}
