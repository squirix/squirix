using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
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
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(state, static item => _ = new PlacementHost(item, "delta"));
        var founder = new PlacementHost(state, "alpha");
        _ = await Assert.That(founder.AdmissionId).IsNull();
        _ = await Assert.That(founder.Budget).IsNotNull();
        var admitted = Join(join);
        var edit = EnrollmentSetup.Enrollment(admitted);
        _ = await Assert.That(edit.CatalogRevision).IsEqualTo(5UL);
        _ = await Assert.That(edit.ClusterId).IsEqualTo(state.ClusterId);
        _ = await Assert.That(edit.AdmissionId).IsEqualTo(join.OperationId);
        _ = await Assert.That(edit.Incarnation).IsEqualTo(delta.Incarnation);
        _ = await Assert.That(EnrollmentSetup.Prepare(edit, Join(join with { OperationId = Guid.NewGuid() }))).IsNull();
        _ = await Assert.That(EnrollmentSetup.Prepare(edit, Join(join with { Node = PlacementSetup.Node("delta") }))).IsNull();
        _ = await Assert.That(EnrollmentSetup.Prepare(edit, admitted with { ClusterId = Guid.NewGuid() })).IsNull();
        _ = await Assert.That(EnrollmentSetup.Prepare(edit, admitted with { Revision = 6 })).IsNull();

        var update = EnrollmentSetup.Prepare(edit, admitted)!;
        var competing = EnrollmentSetup.Enrollment(admitted);
        competing.HostId = "another-host";
        var conflict = EnrollmentSetup.Prepare(competing, admitted)!;
        edit.Capacity = edit.Capacity with { DiskBytes = 1 };
        var accepted = PlacementSetup.Restore(RangeDecisionLedger.Apply(admitted, update, 6, 2));
        _ = await Assert.That(PlacementHost.ConfirmedRevision(accepted, update) != null).IsTrue();
        _ = await Assert.That(PlacementHost.ConfirmedRevision(accepted, conflict) != null).IsFalse();
        _ = await Assert.That(ReferenceEquals(accepted, RangeDecisionLedger.Apply(accepted, conflict, 7, 3))).IsTrue();
        _ = await Assert.That(ReferenceEquals(accepted, RangeDecisionLedger.Apply(accepted, conflict with { ExpectedRevision = 6 }, 7, 3))).IsTrue();
        _ = await Assert.That(new PlacementHost(accepted, "delta").Capacity.DiskBytes).IsEqualTo(100L);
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
        _ = await Assert.That(EnrollmentSetup.Prepare(new PlacementHost(admitted, "delta"), admitted)).IsNull();
        var allowed = EnrollmentSetup.Enrollment(admitted);
        var update = EnrollmentSetup.Prepare(allowed, admitted)!;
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
        allowed.BaselineRequestsPerSecond = 0;
        _ = await Assert.That(EnrollmentSetup.Prepare(allowed, admitted)).IsNull();
    }

    internal static class EnrollmentSetup
    {
        internal static RangeCatalogCommand? Prepare(PlacementHost host, CatalogCheckpoint state)
        {
            _ = Squirix.Server.Node.Services.PlacementEdit.From(host.ToRequest()).Prepare(state, out var update);
            return update;
        }

        internal static PlacementHost Enrollment(CatalogCheckpoint state) => new(state, "delta")
        {
            HostId = "delta",
            FailureDomain = "west",
            MaxReplicas = 3,
            MaxPreferredLeaders = 1,
            Capacity = new ResourceBudget(100, 100, 100, 100, 100),
            ReservedResources = new ResourceBudget(2, 1, 0, 0, 0),
            ReplicaDemand = new ResourceBudget(1, 1, 1, 1, 1),
            DiskWriteBytesPerSecond = 100,
            ReservedDiskWriteBytesPerSecond = 10,
            BaselineP99LatencyTicks = 100,
            BaselineRequestsPerSecond = 10,
        };
    }
}
