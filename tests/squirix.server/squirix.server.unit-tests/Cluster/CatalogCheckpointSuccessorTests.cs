using System;
using System.IO;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Checks what a newer catalog checkpoint may omit from its transfer history.</summary>
public sealed class CatalogCheckpointSuccessorTests
{
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Other = new(4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffBoundary Upper = RangeHostingManifest.Boundary(RangeBoundaryCodec.EndOfSpace / 3U);

    /// <summary>Activation can advance a cursor or publish a new owner, including across skipped snapshots.</summary>
    /// <exception cref="InvalidDataException">Reverse publication failed to restore the source.</exception>
    [Test]
    public void AcceptsCommittedTransferProgress()
    {
        var partial = Decided(Upper);
        partial.ValidateSuccessor(partial with { Revision = 13 });
        var progressed = Publish(partial);
        partial.ValidateSuccessor(progressed);
        var ranges = progressed.Ranges!;
        var metadata = ranges.Metadata;
        var wrong = metadata.Overlays[0] with { Key = "different" };
        var forged = progressed with { Ranges = ranges with { Metadata = metadata with { Overlays = [wrong] } } };
        Reject(forged);
        var record = metadata.Decisions[0];
        var changed = record with { Change = record.Change with { Through = RangeHostingManifest.Boundary(ranges.Routes[0].End, "other") } };
        var rewritten = metadata with { Decisions = [changed], Overlays = [RangeBatchLedger.Overlay(changed)] };
        var alternate = progressed with { Ranges = ranges with { Metadata = rewritten } };
        alternate.Validate();
        Reject(partial, alternate);

        var final = Decided(null);
        var target = Publish(final);
        final.ValidateSuccessor(target);
        var change = final.Ranges!.Metadata.Decisions[0].Change;
        var released = RangeDecisionLedger.Apply(
            target,
            new RangeCatalogCommand(RangeCatalogAction.Release, 13, change, Decision: 12, Cleanup: new HandoffLogPosition(5, 2)),
            14,
            1);
        var reverse = new RangeChange(Id(81), Id(82), 1, 1, change.Successors, [change.Parents[0] with { Id = Id(83), Epoch = 3 }]);
        var reserved = RangeDecisionLedger.Apply(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 14, reverse), 15, 1);
        var confirmed = RangeDecisionLedger.Apply(
            reserved,
            new RangeCatalogCommand(RangeCatalogAction.Commit, 15, reverse, new HandoffLogPosition(10, 2), new HandoffLogPosition(6, 2), new string('b', 64)),
            16,
            1);
        var returned = RangeDecisionLedger.Apply(
            confirmed,
            new RangeCatalogCommand(RangeCatalogAction.Publish, 16, reverse, Decision: 16, Applied: new HandoffLogPosition(7, 2)),
            17,
            1);
        if (returned.Revision != 17 || returned.Ranges!.Routes[0] != reverse.Successors[0])
            throw new InvalidDataException("The reverse publication did not restore the source.");
        final.ValidateSuccessor(returned);
    }

    /// <summary>An explicitly missing learner history is invalid even before assigning a replacement.</summary>
    [Test]
    public void RejectsDefaultLearnerHistory()
    {
        var current = new CatalogCheckpoint(Cluster, 1, CatalogMembership.Bootstrap(Manifest(), 1));
        var next = current with { Revision = 2, MetadataLearners = default };

        current.Validate();
        Reject(next);
        Reject(current, next);
    }

    /// <summary>An accepted decision cannot disappear while the range still belongs to the source.</summary>
    [Test]
    public void RejectsLostCommittedTransfer()
    {
        var current = Decided(Upper);
        var ranges = current.Ranges!;
        var lost = ranges.Metadata with { Decisions = [] };
        Reject(current, current with { Revision = 13, Ranges = ranges with { Metadata = lost } });
        var decision = ranges.Metadata.Decisions[0];
        var reset = new RangeDecision(decision.Change, decision.Reservation);
        Reject(current, current with { Revision = 13, Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [reset] } } });
        var parent = decision.Change.Parents[0];
        var replacement = parent with { Id = Other, Owner = ranges.Routes[2].Owner, Epoch = 2 };
        var wrongOwner = ranges with
        {
            Revision = 13,
            Routes = ranges.Routes.SetItem(0, replacement),
            Metadata = lost with { Retired = lost.Retired.Add(parent.Id) },
        };
        Reject(current, current with { Revision = 13, Ranges = wrongOwner });
    }

    /// <summary>Only bootstrap can create genesis identities.</summary>
    [Test]
    public void RejectsNewGenesisIdentity()
    {
        var original = CatalogMembership.Bootstrap(Manifest(), 1);
        var current = new CatalogCheckpoint(Cluster, 3, original);
        var joined = new CatalogAdmission(Node("delta"), Other, 4);
        var valid = new CatalogMembership(Cluster, 4, original.Admissions.Add(joined), true);
        var invalid = new CatalogMembership(Cluster, 4, original.Admissions.Add(joined with { OperationId = Guid.Empty }), true);

        current.ValidateSuccessor(current with { Revision = 4, Membership = valid });
        Reject(current, current with { Revision = 4, Membership = invalid });
    }

    /// <summary>A retired metadata identity cannot reappear in replacement plans or in the voter projection.</summary>
    [Test]
    public void RejectsRetiredMetadataIdentity()
    {
        var original = CatalogMembership.Bootstrap(Manifest(), 1);
        var members = new CatalogMembership(
            Cluster,
            3,
            original.Admissions.Add(new CatalogAdmission(Node("delta"), Source, 2)).Add(new CatalogAdmission(Node("echo"), Target, 3)),
            true);
        var plan = new CatalogLearnerPlan(Source, Cluster, "delta", "alpha");
        var first = new CatalogLearnerAssignment(plan, 4, new CatalogLearnerProof(Cluster, Source, 2, 4), 5, new CatalogLearnerPromotion(Cluster, Source, 6, 2), 6);
        var voting = new CatalogMetadataVoting(6, 2, ["delta", "bravo", "charlie"], new string('A', 64));
        var current = new CatalogCheckpoint(Cluster, 6, members) { MetadataLearners = [first], MetadataVoting = voting };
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

    /// <summary>Placements must be valid at the checkpoint revision for its admitted membership.</summary>
    [Test]
    public void ValidatesPlacementInCheckpointContext()
    {
        var original = CatalogMembership.Bootstrap(Manifest(), 1);
        var candidate = new CatalogAdmission(Node("delta"), Other, 4);
        var expanded = new CatalogMembership(Cluster, 4, original.Admissions.Add(candidate), true);
        var plan = new CatalogGroupPlan(Target, Source, "alpha", ["alpha", "bravo", "delta"]);
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 6, null, 0)], expanded, 8);

        new CatalogCheckpoint(Cluster, 8, expanded) { Groups = groups }.Validate();
        new CatalogCheckpoint(Cluster, 5, expanded).Validate();
        Reject(new CatalogCheckpoint(Cluster, 5, expanded) { Groups = groups });
        Reject(new CatalogCheckpoint(Cluster, 8, original) { Groups = groups });
    }

    private static CatalogCheckpoint Decided(HandoffBoundary? upper)
    {
        var initial = RangeHostingManifest.CreateReady(Manifest());
        var routes = initial.Ranges!.Routes;
        var parent = routes[0];
        var change = new RangeChange(Id(50), Id(51), 1, 1, [parent], [parent with { Id = Id(52), Owner = routes[1].Owner, Epoch = 2 }])
        {
            Through = upper,
        };
        var reserved = RangeDecisionLedger.Apply(initial, new RangeCatalogCommand(RangeCatalogAction.Reserve, initial.Revision, change), 9, 1);
        var decided = RangeDecisionLedger.Apply(
            reserved,
            new RangeCatalogCommand(RangeCatalogAction.Commit, 9, change, new HandoffLogPosition(4, 2), new HandoffLogPosition(8, 2), new string('a', 64)),
            12,
            1);
        return decided.Revision == 12 ? decided : throw new InvalidDataException("Expected a committed range decision.");
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static GenesisManifest Manifest() => RangeHostingManifest.Create(Cluster, [Node("alpha"), Node("bravo"), Node("charlie")]);

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Guid.NewGuid(),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogCheckpoint Publish(CatalogCheckpoint checkpoint)
    {
        var change = checkpoint.Ranges!.Metadata.Decisions[0].Change;
        var result = RangeDecisionLedger.Apply(
            checkpoint,
            new RangeCatalogCommand(RangeCatalogAction.Publish, 12, change, Decision: 12, Applied: new HandoffLogPosition(9, 2)),
            13,
            1);
        return result.Revision == 13 ? result : throw new InvalidDataException("Expected a published range.");
    }

    private static void Reject(CatalogCheckpoint checkpoint) => _ = NodeExceptionAssert.For<InvalidDataException>().Throws(checkpoint, static state => state.Validate());

    private static void Reject(CatalogCheckpoint current, CatalogCheckpoint successor) => _ = NodeExceptionAssert.For<InvalidDataException>()
                                                                                                                 .Throws(
                                                                                                                      (current, successor),
                                                                                                                      static pair => pair.current.ValidateSuccessor(
                                                                                                                          pair.successor));
}
