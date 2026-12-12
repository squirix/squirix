using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks durable admission before routing is available and while an existing map remains current.</summary>
public sealed class CatalogMembershipTests
{
    private static readonly Guid Cluster = Id(11);
    private static readonly Guid Operation = Id(19);

    /// <summary>Retrying admission using a reopened catalog returns the original admitted node and operation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AdmissionRetryUsesDurableIdentity(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("admission-retry");
        var store = new CatalogCheckpointStore(directory);
        var original = Bootstrap();
        await store.WriteAsync(new CatalogCheckpoint(Cluster, 1, null, original), cancellationToken);

        var request = Request();
        var (admitted, first) = original.ApplyAdmission(request, "d", 2);
        await store.WriteAsync(new CatalogCheckpoint(Cluster, 2, null, admitted), cancellationToken);

        var restored = await new CatalogCheckpointStore(directory).ReadAsync(cancellationToken);
        var (retry, response) = restored!.Membership!.ApplyAdmission(request, "d", 3);
        _ = await Assert.That(restored.Slots).IsNull();
        _ = await Assert.That(retry.Admissions.Length).IsEqualTo(4);
        _ = await Assert.That(retry.Revision).IsEqualTo(2UL);
        _ = await Assert.That(response!.OperationId).IsEqualTo(Operation);
        _ = await Assert.That(response).IsEqualTo(first);
        _ = await Assert.That(response.Node.RespAddress).IsEqualTo(new Uri("rediss://d.example:7200"));
    }

    /// <summary>Admission advances catalog state while the existing route and its epoch remain valid.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AdmissionDoesNotAdvanceSlotRevision(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("admission-routing");
        var store = new CatalogCheckpointStore(directory);
        var original = Bootstrap();
        var slots = new CatalogSlotMap(2, [new CatalogSlotRange(0, 16384, Id(4), 1)]);
        await store.WriteAsync(new CatalogCheckpoint(Cluster, 2, slots, original), cancellationToken);

        var (admitted, _) = original.ApplyAdmission(Request(), "d", 3);
        await store.WriteAsync(new CatalogCheckpoint(Cluster, 3, slots, admitted), cancellationToken);

        var restored = await new CatalogCheckpointStore(directory).ReadAsync(cancellationToken);
        _ = await Assert.That(restored!.Revision).IsEqualTo(3UL);
        _ = await Assert.That(restored.Slots!.Revision).IsEqualTo(2UL);
        _ = await Assert.That(restored.Slots.Find(6000).Epoch).IsEqualTo(1UL);
        _ = await Assert.That(restored.Membership!.Admissions.Length).IsEqualTo(4);
    }

    /// <summary>Refuses conflicts in cluster identity, peer identity, protocol, addresses and disk incarnation.</summary>
    /// <param name="fault">The control identifying the incompatible join field.</param>
    /// <exception cref="InvalidOperationException">The requested fixture is unknown.</exception>
    [Test]
    [Arguments("cluster")]
    [Arguments("peer")]
    [Arguments("protocol")]
    [Arguments("op")]
    [Arguments("disk")]
    [Arguments("address")]
    [Arguments("nativePlaintext")]
    [Arguments("respPlaintext")]
    [Arguments("incarnation")]
    [Arguments("revision")]
    public async Task RefusesConflictingAdmission(string fault)
    {
        var request = Request();
        var (admitted, _) = Bootstrap().ApplyAdmission(request, "d", 2);
        var data = fault switch
        {
            "cluster" => (request with { ClusterId = Id(12) }, "d", 3UL),
            "peer" => (request, "e", 3UL),
            "protocol" => (request with { ProtocolVersion = 2 }, "d", 3UL),
            "op" => (request with { Node = Node("e", 6) }, "e", 3UL),
            "disk" => (request with { OperationId = Id(20), Node = Node("d", 6) }, "d", 3UL),
            "address" => (request with { OperationId = Id(20), Node = Node("e", 6) with { NativeAddress = request.Node.NativeAddress } }, "e", 3UL),
            "nativePlaintext" => (request with { OperationId = Id(20), Node = Node("e", 6) with { NativeAddress = new Uri("tcp://e.example:6000") } }, "e", 3UL),
            "respPlaintext" => (request with { OperationId = Id(20), Node = Node("e", 6) with { RespAddress = new Uri("redis://e.example:7200") } }, "e", 3UL),
            "incarnation" => (request with { OperationId = Id(20), Node = Node("e", 4) }, "e", 3UL),
            "revision" => (request with { OperationId = Id(20), Node = Node("e", 6) }, "e", 2UL),
            _ => throw new InvalidOperationException("Unknown admission fixture."),
        };

        var (unchanged, refused) = admitted.ApplyAdmission(data.Item1, data.Item2, data.Item3);
        _ = await Assert.That(refused).IsNull();
        _ = await Assert.That(unchanged.Revision).IsEqualTo(2UL);
        _ = await Assert.That(unchanged.Admissions.Length).IsEqualTo(4);
    }

    /// <summary>A newer checkpoint cannot discard an existing admission.</summary>
    [Test]
    public void RefusesMembershipRollback()
    {
        var original = Bootstrap();
        var (admitted, _) = original.ApplyAdmission(Request(), "d", 2);
        var checkpoint = new CatalogCheckpoint(Cluster, 2, null, admitted);
        var stale = new CatalogCheckpoint(Cluster, 3, null, original);

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((checkpoint, stale), static pair => pair.checkpoint.ValidateSuccessor(pair.stale));
    }

    /// <summary>A new admission must follow the last committed catalog checkpoint.</summary>
    /// <param name="index">The proposed admission index.</param>
    /// <param name="accepted">Whether that index is beyond the previous snapshot.</param>
    [Test]
    [Arguments(50UL, false)]
    [Arguments(100UL, false)]
    [Arguments(101UL, true)]
    public void ValidatesAdmissionAtCheckpoint(ulong index, bool accepted)
    {
        var original = Bootstrap();
        var current = new CatalogCheckpoint(Cluster, 100, null, original);
        var (membership, _) = original.ApplyAdmission(Request(), "d", index);
        var successor = current with { Revision = 101, Membership = membership };
        if (accepted)
            current.ValidateSuccessor(successor);
        else
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((current, successor), static pair => pair.current.ValidateSuccessor(pair.successor));
    }

    /// <summary>A reverse replacement cannot occupy the pending slot after retirement.</summary>
    [Test]
    public async Task RetiredVoterCannotBlockNextReplacement()
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a", 1), Node("b", 2), Node("c", 3)]);
        var membership = Bootstrap().ApplyAdmission(Request(), "d", 2).Membership;
        var next = new CatalogJoinRequest(Cluster, Id(20), CatalogMembership.AdmissionVersion, Node("e", 5));
        var first = new CatalogLearnerPlan(Id(21), Cluster, "d", "c");
        var state = new CatalogCheckpoint(Cluster, 8, null, membership.ApplyAdmission(next, "e", 8).Membership)
        {
            MetadataVoting = new CatalogMetadataVoting(7, 2, ["a", "b", "d"], new string('a', 64)),
            MetadataLearners = [new CatalogLearnerAssignment(first, 3, Promotion: new CatalogLearnerPromotion(Cluster, first.OperationId, 7, 2), PromotionRevision: 7)],
        };
        var reverse = new CatalogLearnerPlan(Id(22), Cluster, "c", "d");
        _ = await Assert.That(CatalogMetadataLearners.CanAssign(state, reverse, manifest)).IsFalse();
        var rejected = CatalogMetadataLearners.Assign(state, reverse, manifest, 9);
        _ = await Assert.That(CatalogMetadataLearners.Pending(rejected.MetadataLearners)).IsNull();
        var valid = new CatalogLearnerPlan(Id(23), Cluster, "e", "d");
        var accepted = CatalogMetadataLearners.Assign(rejected, valid, manifest, 10);
        _ = await Assert.That(CatalogMetadataLearners.Pending(accepted.MetadataLearners)?.Plan).IsEqualTo(valid);
    }

    private static CatalogMembership Bootstrap() =>
        CatalogMembership.Bootstrap(new GenesisManifest(1, Cluster, [Node("a", 1), Node("b", 2), Node("c", 3)]), 1);

    private static CatalogJoinRequest Request() => new(Cluster, Operation, CatalogMembership.AdmissionVersion, Node("d", 4));

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
