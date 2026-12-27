using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangePlacementIntentTests
{
    /// <summary>Checks that enrollment binds the authenticated join and exact revision.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task EnrollmentBindsJoinAndRevision()
    {
        var (state, _) = PlacementSetup.Create();
        var delta = PlacementSetup.Node("delta");
        var join = CatalogJoinRequest.ForRange(state.ClusterId, Guid.NewGuid(), delta, 3);
        var (_, admission) = state.Membership!.ApplyAdmission(join, "bravo", 5);
        _ = await Assert.That(admission).IsNull();
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(state, static item => _ = new SquirixPlacementHost(item, "delta"));
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(state, static item => _ = new SquirixPlacementHost(item, "alpha"));
        var admitted = Join(join);
        var edit = EnrollmentSetup.Enrollment(admitted);
        _ = await Assert.That(edit.CatalogRevision).IsEqualTo(5UL);
        _ = await Assert.That(edit.ClusterId).IsEqualTo(state.ClusterId);
        _ = await Assert.That(edit.AdmissionId).IsEqualTo(join.OperationId);
        _ = await Assert.That(edit.Incarnation).IsEqualTo(delta.Incarnation);
        _ = await Assert.That(edit.Update(Join(join with { OperationId = Guid.NewGuid() }))).IsNull();
        _ = await Assert.That(edit.Update(Join(join with { Node = PlacementSetup.Node("delta") }))).IsNull();
        _ = await Assert.That(edit.Update(admitted with { ClusterId = Guid.NewGuid() })).IsNull();
        _ = await Assert.That(edit.Update(admitted with { Revision = 6 })).IsNull();

        var update = edit.Update(admitted)!;
        var competing = EnrollmentSetup.Enrollment(admitted);
        competing.Host = "another-host";
        var conflict = competing.Update(admitted)!;
        edit.Capacity.DiskBytes = 1;
        var accepted = PlacementSetup.Restore(RangeDecisionLedger.Apply(admitted, update, 6, 2));
        _ = await Assert.That(SquirixPlacementHost.Confirmed(accepted, update)).IsTrue();
        _ = await Assert.That(SquirixPlacementHost.Confirmed(accepted, conflict)).IsFalse();
        _ = await Assert.That(ReferenceEquals(accepted, RangeDecisionLedger.Apply(accepted, conflict, 7, 3))).IsTrue();
        _ = await Assert.That(ReferenceEquals(accepted, RangeDecisionLedger.Apply(accepted, conflict with { ExpectedRevision = 6 }, 7, 3))).IsTrue();
        _ = await Assert.That(new SquirixPlacementHost(accepted, "delta").Capacity.DiskBytes).IsEqualTo(100L);
        _ = await Assert.That(accepted.Ranges!.Routes[0]).IsEqualTo(state.Ranges!.Routes[0]);
        _ = await Assert.That(accepted.Groups!.FindPlacement(Group)!.EffectiveVoters.AsSpan().Contains("delta")).IsFalse();
        admitted.ValidateSuccessor(accepted);
        return;

        CatalogCheckpoint Join(CatalogJoinRequest request)
        {
            return state with { Membership = state.Membership.ApplyAdmission(request, delta.NodeId, 5).Membership, Revision = 5 };
        }
    }

    /// <summary>Checks that enrollment requires real rates and space for recovery.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task EnrollmentRequiresRecoveryRatesAndSpace()
    {
        var (state, _) = PlacementSetup.Create();
        var request = CatalogJoinRequest.ForRange(state.ClusterId, Guid.NewGuid(), PlacementSetup.Node("delta"), 3);
        var admitted = state with { Membership = state.Membership!.ApplyAdmission(request, "delta", 5).Membership, Revision = 5 };
        _ = await Assert.That(new SquirixPlacementHost(admitted, "delta").Update(admitted)).IsNull();
        var allowed = EnrollmentSetup.Enrollment(admitted);
        var update = allowed.Update(admitted)!;
        var host = update.Host!;
        foreach (var invalid in new[]
                 {
                     host with { Host = "ALPHA" }, host with { Domain = " invalid" }, host with { Host = "wrong\uD800" },
                     host with { Foreground = null }, host with { Foreground = host.Foreground! with { ControlP99Ticks = 0 } },
                     host with { Foreground = host.Foreground with { ReservedDiskBytesPerSecond = host.Foreground.DiskBytesPerSecond } },
                     host with { Capacity = host.Capacity with { Cpu = 0 } }, host with { LeaderLimit = host.ReplicaLimit + 1 },
                     host with { Reserved = host.Reserved with { Disk = 78 } },
                     host with { PerReplica = host.PerReplica with { Memory = 26 } },
                     host with { PerReplica = host.PerReplica with { Network = 11 } },
                 })
        {
            var next = RangeDecisionLedger.Apply(admitted, update with { Host = invalid }, 6, 1);
            _ = await Assert.That(ReferenceEquals(next, admitted)).IsTrue();
        }

        var budget = admitted.Ranges!.Metadata.Budget!;
        var malformed = PlacementSetup.WithBudget(
            admitted with { Revision = 6 },
            budget with
            {
                Hosts = budget.Hosts.Add(host with { EnrolledAt = 6, Foreground = null }),
            });
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(malformed, static item => item.Validate());
        allowed.ControlRequestsPerSecond = 0;
        _ = await Assert.That(allowed.Update(admitted)).IsNull();
    }

    private static class EnrollmentSetup
    {
        internal static SquirixPlacementHost Enrollment(CatalogCheckpoint state) => new(state, "delta")
        {
            Host = "delta",
            Domain = "west",
            ReplicaLimit = 3,
            LeaderLimit = 1,
            Capacity = { MemoryBytes = 100, DiskBytes = 100, CpuTicksPerSecond = 100, NetworkBytesPerSecond = 100, FlushTicks = 100 },
            Reserved = { MemoryBytes = 2, DiskBytes = 1 },
            PerReplica = { MemoryBytes = 1, DiskBytes = 1, CpuTicksPerSecond = 1, NetworkBytesPerSecond = 1, FlushTicks = 1 },
            DiskBytesPerSecond = 100,
            ReservedDiskBytesPerSecond = 10,
            ControlP99Ticks = 100,
            ControlRequestsPerSecond = 10,
        };
    }
}
