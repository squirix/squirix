using System;
using System.IO;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Checks what a newer catalog checkpoint may omit from its transfer history.</summary>
public sealed class CatalogCheckpointSuccessorTests
{
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Other = new(4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffBoundary Upper = new("ff", "aa");

    /// <summary>An accepted decision cannot disappear while the slot still belongs to the source.</summary>
    [Test]
    public void RejectsLostCommittedTransfer()
    {
        var current = Decided(Upper);
        Reject(current, current with { Revision = 13, Transfers = [] });
        Reject(current, current with { Revision = 13, Transfers = [current.Transfers[0] with { Batch = null }] });
        var wrongOwner = current.Slots!.Move(0, current.Slots.Find(0), Other, 13);
        Reject(current, current with { Revision = 13, Slots = wrongOwner, Transfers = [] });
    }

    /// <summary>Activation can advance a cursor or publish a new owner, including across skipped snapshots.</summary>
    [Test]
    public void AcceptsCommittedTransferProgress()
    {
        var partial = Decided(Upper);
        partial.ValidateSuccessor(partial with { Revision = 13 });
        var progressed = partial.Transfers[0] with { Cursor = Upper, CursorIndex = 13, Batch = null };
        partial.ValidateSuccessor(partial with { Revision = 13, Transfers = [progressed] });
        Reject(
            partial,
            partial with
            {
                Revision = 13,
                Transfers = [progressed with { Cursor = new HandoffBoundary("ff", "01") }],
            });

        var final = Decided(null);
        var target = final.Slots!.Move(0, final.Slots.Find(0), Target, 13);
        final.ValidateSuccessor(final with { Revision = 13, Slots = target, Transfers = [] });
        var returned = target.Move(0, target.Find(0), Source, 14);
        final.ValidateSuccessor(final with { Revision = 14, Slots = returned, Transfers = [] });
    }

    /// <summary>Placements must be valid at the checkpoint revision for its admitted membership.</summary>
    [Test]
    public void ValidatesPlacementInCheckpointContext()
    {
        var original = CatalogMembership.Bootstrap(Manifest(), 1);
        var candidate = new CatalogAdmission(Node("delta"), Other, 4);
        var expanded = new CatalogMembership(Cluster, 4, original.Admissions.Add(candidate));
        var plan = new CatalogGroupPlan(Target, Source, "alpha", ["alpha", "bravo", "delta"]);
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 6, null, 0)], expanded, 8);

        new CatalogCheckpoint(Cluster, 8, null, expanded) { Groups = groups }.Validate();
        new CatalogCheckpoint(Cluster, 5, null, expanded).Validate();
        Reject(new CatalogCheckpoint(Cluster, 5, null, expanded) { Groups = groups });
        Reject(new CatalogCheckpoint(Cluster, 8, null, original) { Groups = groups });
    }

    /// <summary>Only bootstrap can create genesis identities.</summary>
    [Test]
    public void RejectsNewGenesisIdentity()
    {
        var original = CatalogMembership.Bootstrap(Manifest(), 1);
        var current = new CatalogCheckpoint(Cluster, 3, null, original);
        var joined = new CatalogAdmission(Node("delta"), Other, 4);
        var valid = new CatalogMembership(Cluster, 4, original.Admissions.Add(joined));
        var invalid = new CatalogMembership(Cluster, 4, original.Admissions.Add(joined with { OperationId = Guid.Empty }));

        current.ValidateSuccessor(current with { Revision = 4, Membership = valid });
        Reject(current, current with { Revision = 4, Membership = invalid });
    }

    /// <summary>An explicitly missing learner history is invalid even before assigning a replacement.</summary>
    [Test]
    public void RejectsDefaultLearnerHistory()
    {
        var current = new CatalogCheckpoint(Cluster, 1, null, CatalogMembership.Bootstrap(Manifest(), 1));
        var next = current with { Revision = 2, MetadataLearners = default };

        current.Validate();
        Reject(next);
        Reject(current, next);
    }

    /// <summary>A retired metadata identity cannot reappear in replacement plans or in the voter projection.</summary>
    [Test]
    public void RejectsRetiredMetadataIdentity()
    {
        var original = CatalogMembership.Bootstrap(Manifest(), 1);
        var members = new CatalogMembership(Cluster, 3, original.Admissions.Add(new CatalogAdmission(Node("delta"), Source, 2)).Add(new CatalogAdmission(Node("echo"), Target, 3)));
        var plan = new CatalogLearnerPlan(Source, Cluster, "delta", "alpha");
        var first = new CatalogLearnerAssignment(plan, 4, new CatalogLearnerProof(Cluster, Source, 2, 4), 5, new CatalogLearnerPromotion(Cluster, Source, 6, 2), 6);
        var voting = new CatalogMetadataVoting(6, 2, ["delta", "bravo", "charlie"], new string('A', 64));
        var current = new CatalogCheckpoint(Cluster, 6, null, members) { MetadataLearners = [first], MetadataVoting = voting };
        var fresh = new CatalogLearnerAssignment(new CatalogLearnerPlan(Target, Cluster, "echo", "delta"), 7);
        var next = current with { Revision = 7, MetadataLearners = current.MetadataLearners.Add(fresh) };
        var retiredCandidate = next with { MetadataLearners = [first, fresh with { Plan = fresh.Plan with { CandidateNodeId = "alpha" } }] };
        var retiredVictim = next with { MetadataLearners = [first, fresh with { Plan = fresh.Plan with { ReplacedNodeId = "alpha" } }] };
        var retiredVoter = current with { Revision = 7, MetadataVoting = voting with { Index = 7, Voters = ["alpha", "bravo", "charlie"] } };

        current.Validate();
        next.Validate();
        current.ValidateSuccessor(next);

        Reject(retiredCandidate);
        Reject(current, retiredCandidate);
        Reject(retiredVictim);
        Reject(current, retiredVictim);
        Reject(retiredVoter);
        Reject(current, retiredVoter);
    }

    private static GenesisManifest Manifest() => new(GenesisManifest.CurrentVersion, Cluster, [Node("alpha"), Node("bravo"), Node("charlie")]);

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Guid.NewGuid(),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static void Reject(CatalogCheckpoint checkpoint) => _ = NodeExceptionAssert.For<InvalidDataException>().Throws(checkpoint, static state => state.Validate());

    private static CatalogCheckpoint Decided(HandoffBoundary? upper)
    {
        var slots = new CatalogSlotMap(5, [new CatalogSlotRange(0, RedisHashSlot.Count, Source, 1)]);
        var decision = new CatalogTransferDecision(new HandoffLogPosition(4, 1), new HandoffLogPosition(8, 2), new string('a', 64));
        return new CatalogCheckpoint(Cluster, 12, slots, null)
        {
            Transfers = [new CatalogTransferClaim(0, Source, Target, 1, 6, Batch: new CatalogTransferBatch(9, upper, decision, 12))],
        };
    }

    private static void Reject(CatalogCheckpoint current, CatalogCheckpoint successor) => _ = NodeExceptionAssert.For<InvalidDataException>()
                                                                                                                 .Throws(
                                                                                                                      (current, successor),
                                                                                                                      static pair => pair.current.ValidateSuccessor(
                                                                                                                          pair.successor));
}
