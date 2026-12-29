using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks the admission boundary of a dynamic mutation with no retained outcome.</summary>
public sealed class ReplicaOperationWindowTests : ServerUnitTestBase
{
    /// <summary>Only fresh versioned client identities can create a new effect.</summary>
    [Test]
    public async Task ClientIdentityIsAdmissibleOnceIssued()
    {
        var current = RpcOperationIdentity.New();
        var now = TimeProvider.System.GetUtcNow();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(current, now)).IsTrue();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(current, now + PolicyOptions.RfIdempotencyRetryWindow)).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(Guid.NewGuid().ToString("N"), now)).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(string.Empty, now)).IsFalse();
    }

    /// <summary>A fast client and a slow successor cannot jointly reopen an expired operation.</summary>
    [Test]
    public async Task CollectedIdRefusedAtSkewBoundary()
    {
        var now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var skew = PolicyOptions.RfIdempotencyClockSkewAllowance;
        var retention = TimeSpan.FromTicks(PolicyOptions.RfIdempotencyMinRetentionTicks);
        var latest = Guid.CreateVersion7(now + skew).ToString("N");
        var successor = now + retention - skew;
        _ = await Assert.That(ReplicaOperationWindow.CanStart(latest, now)).IsTrue();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(latest, now.AddMilliseconds(-1))).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(latest, successor.AddMilliseconds(-1))).IsTrue();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(latest, successor)).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(Guid.CreateVersion7(successor).ToString("N"), successor)).IsTrue();
    }

    /// <summary>Delayed handoff images cannot lower an imported rejection floor.</summary>
    [Test]
    public async Task IntervalFloorIsMonotonic()
    {
        var epoch = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var floors = new GroupRetryHistory();
        var item = new ReplicaHandoffImageItem(Floor: epoch.ToUnixTimeMilliseconds());
        var bytes = ReplicaHandoffImageCodec.Encode(in item);
        var decoded = ReplicaHandoffImageCodec.Decode(bytes.AsMemory(ReplicaHandoffImageCodec.PrefixLength));
        floors.Advance(0, decoded.Floor!.Value);
        var id = Guid.CreateVersion7(epoch).ToString("N");
        _ = await Assert.That(ReplicaOperationWindow.CanStart(id, epoch, floors.Read(0))).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(id, epoch, floors.Read(1))).IsTrue();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(Guid.CreateVersion7(epoch.AddMilliseconds(1)).ToString("N"), epoch, floors.Read(0))).IsTrue();
        floors.Advance(ulong.MaxValue, epoch.ToUnixTimeMilliseconds());
        var snapshot = floors.Capture();
        var restored = new GroupRetryHistory();
        restored.Merge(snapshot);
        _ = await Assert.That(restored.Read(ulong.MaxValue)).IsEqualTo(epoch.ToUnixTimeMilliseconds());
        _ = await Assert.That(restored.Read(ulong.MaxValue - 1)).IsEqualTo(-1L);
        _ = await Assert.That(GroupRetryHistory.IsValid(RangeRetryCheckpoint.Pack([new RangeRejectionFloor(0, 2, 1)], []))).IsFalse();
        floors.Advance(0, epoch.ToUnixTimeMilliseconds() + 1);
        floors.Merge(snapshot);
        _ = await Assert.That(floors.Read(0)).IsEqualTo(epoch.ToUnixTimeMilliseconds() + 1);
        _ = await Assert.That(GroupRetryHistory.IsValid(snapshot.AsSpan(1))).IsFalse();
        _ = await Assert.That(GroupRetryHistory.IsValid([.. snapshot, .. snapshot])).IsFalse();
    }

    /// <summary>A checkpoint preserves independent inclusive rejection boundaries and rejects malformed images.</summary>
    [Test]
    public async Task IntervalFloorRoundTrips()
    {
        var epoch = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var item = new ReplicaHandoffImageItem(Floor: epoch.ToUnixTimeMilliseconds());
        var bytes = ReplicaHandoffImageCodec.Encode(in item);
        var decoded = ReplicaHandoffImageCodec.Decode(bytes.AsMemory(ReplicaHandoffImageCodec.PrefixLength));
        RangeRejectionFloor[] floors = [new(0, 1, decoded.Floor!.Value), new(1, RangeBoundaryCodec.EndOfSpace, -1)];
        var id = Guid.CreateVersion7(epoch).ToString("N");
        _ = await Assert.That(ReplicaOperationWindow.CanStart(id, epoch, floors[0].Issued)).IsFalse();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(id, epoch, floors[1].Issued)).IsTrue();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(Guid.CreateVersion7(epoch.AddMilliseconds(1)).ToString("N"), epoch, floors[0].Issued)).IsTrue();
        var snapshot = RangeRetryCheckpoint.Pack(floors, []);
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(snapshot, out var restored, out _)).IsTrue();
        _ = await Assert.That(restored.AsSpan().SequenceEqual(floors)).IsTrue();
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(snapshot.AsSpan(1), out _, out _)).IsFalse();
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack([.. snapshot, .. snapshot], out _, out _)).IsFalse();
    }
}
