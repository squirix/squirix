using System;
using System.IO;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Applies one committed metadata record to the current immutable catalog view.</summary>
internal static class CatalogLogApply
{
    internal static CatalogCheckpoint Apply(CatalogCheckpoint? state, CatalogGenesisFile genesis, in FollowerLogEntry entry, bool rangeFormat = false)
    {
        var next = Reduce(state, genesis, in entry, rangeFormat);
        if (!rangeFormat)
            return next;

        var ranges = next.Ranges ?? new RangeCatalogState(
            0,
            [],
            new RangeCatalogMetadata(new RangeCatalogPolicy(1, entry.LogIndex, true, false, 4000, 8000, 1), [], [], [])
            {
                Budget = genesis.Manifest.PlacementBudget,
                Evaluations = genesis.Manifest.EnablePlacementEvaluations ? [] : default,
                Transfers = genesis.Manifest.EnableLeadershipTransfers ? [] : default,
                NamespaceQuota = RangeNamespaceQuota.From(genesis.Manifest),
            });
        return next with { Revision = entry.LogIndex, Ranges = ranges };
    }

    private static CatalogCheckpoint ApplyAdmission(CatalogCheckpoint state, CatalogMembership membership, CatalogLogCommand command)
    {
        var (updated, _) = membership.ApplyAdmission(command.Join!, command.AuthenticatedNode!, command.Index);
        return state with { Membership = updated };
    }

    private static CatalogCheckpoint ApplyCatalogCommand(CatalogCheckpoint? state, CatalogGenesisFile genesis, CatalogLogCommand command) => command.Operation switch
    {
        _ when state?.Ranges?.Metadata.Removal is { } removal && !removal.Allows(state, command) => state,
        CatalogOperation.FinishRemoval when state != null => command.Removal!.Finish(state, command.Index),
        CatalogOperation.BeginRemoval when state != null => command.Removal!.Apply(state, genesis.Manifest, command.Index),
        CatalogOperation.Genesis => ApplyGenesis(state, genesis, command),
        CatalogOperation.AssignMetadataLearner when state?.Membership != null => CatalogMetadataLearners.Assign(state, command.Learner!, genesis.Manifest, command.Index),
        CatalogOperation.MetadataLearnerReady when state?.Membership != null => CatalogMetadataLearners.RecordProof(state, command.LearnerProof!, command.Index),
        _ => ApplyMutation(state, command),
    };

    private static CatalogCheckpoint ApplyGenesis(CatalogCheckpoint? state, CatalogGenesisFile genesis, CatalogLogCommand command) =>
        string.Equals(command.GenesisDigest, genesis.Digest, StringComparison.Ordinal)
            ? PublishGenesis(state, genesis, command)
            : throw new InvalidDataException("Catalog genesis command conflicts with the durable manifest.");

    private static CatalogCheckpoint ApplyMutation(CatalogCheckpoint? state, CatalogLogCommand command) => state?.Membership is { } membership
        ? command.Operation switch
        {
            CatalogOperation.Admit => ApplyAdmission(state, membership, command),
            CatalogOperation.DeclareGroup => DeclareGroup(state, membership, command),
            CatalogOperation.GroupReady => MarkReady(state, membership, command),

            // A correctly shaped proposal can precede a committed group proof. Consume its
            // index without publishing a partial map or interrupting subsequent replay.
            CatalogOperation.Range when command.Range is { Action: RangeCatalogAction.Initial } initial && !InitialGroupsReady(state, initial) => state,
            CatalogOperation.Range => RangeDecisionLedger.Apply(state, command.Range!, command.Index, command.Term),
            CatalogOperation.TransferLeadership or CatalogOperation.EvaluatePlacement => ApplyManual(state, command),
            CatalogOperation.PlacementIntent => command.Intent!.Apply(state, command.Index),
            CatalogOperation.AssignLearner when state.Ranges?.Metadata.Placement.Pins(command.Learner!.GroupId) == true ||
                                                RangeDecisionLedger.Uses(state, command.Learner!.GroupId) ||
                                                RangeGroupLifecycle.IsDraining(state, command.Learner.GroupId) => state,
            CatalogOperation.AssignLearner when state.Ranges != null && state.Ranges.Metadata.Budget?.AllowsLearner(state, command.Learner) != true => state,
            CatalogOperation.AssignLearner => state with { Groups = state.Groups?.AssignLearner(command.Learner, membership, command.Index) },
            CatalogOperation.LearnerReady => state with { Groups = state.Groups?.RecordLearnerProof(command.LearnerProof!, membership, command.Index) },
            CatalogOperation.LearnerPromoted => state with { Groups = state.Groups?.RecordLearnerPromotion(command.LearnerPromotion!, membership, command.Index) },
            _ => throw new InvalidDataException("Catalog command kind is unsupported here."),
        }
        : throw new InvalidDataException("Catalog mutation precedes genesis.");

    private static CatalogCheckpoint ApplyReplacement(CatalogCheckpoint state, GenesisManifest genesis, ReplicaVotingRecord voting)
    {
        if (CatalogMetadataLearners.Pending(state.MetadataLearners) is not { } learner)
            return state;

        var (incoming, leaving) = (learner.Plan.CandidateNodeId, learner.Plan.ReplacedNodeId);
        if (learner.Proof == null || learner.ProofRevision >= voting.Index || !voting.CanVoteInNewConfiguration(incoming) || voting.CanVoteInNewConfiguration(leaving) ||
            voting.CanVote(leaving) != voting.IsJoint)
            throw new InvalidDataException("Committed metadata voting disagrees with its authorized replacement.");

        ValidateRetainedVoters(state.MetadataVoting, genesis, voting, leaving);

        return voting.IsJoint ? state : CatalogMetadataLearners.Complete(state, learner, voting.Index, voting.Term);
    }

    private static CatalogCheckpoint ApplyVoting(CatalogCheckpoint? state, GenesisManifest genesis, in FollowerLogEntry entry)
    {
        var voting = DecodeVoting(in entry);
        var projection = CatalogVotingProjection.Create(voting);
        if (projection.StableCount != genesis.Voters.Length || (voting.Index == 1 && projection.IsJoint))
            throw new InvalidDataException("Metadata voting does not match the authorized genesis quorum.");

        if (voting.Index > 1)
        {
            projection.Validate(state?.Membership, voting.Index);
            return ApplyReplacement(state!, genesis, voting) with { MetadataVoting = projection };
        }

        foreach (var voter in projection.Voters)
        {
            if (!genesis.IsVoter(voter))
                throw new InvalidDataException("The initial metadata voting record disagrees with the authorized genesis.");
        }

        return state ?? new CatalogCheckpoint(genesis.ClusterId, entry.LogIndex, null);
    }

    private static CatalogCheckpoint DeclareGroup(CatalogCheckpoint state, CatalogMembership membership, CatalogLogCommand command)
    {
        if (state.Ranges != null && !RangeGroupAdmission.Allows(state, command.Plan!))
            return state;

        var groups = state.Groups ?? new CatalogGroupDirectory([], membership, command.Index);
        var declared = groups.Declare(command.Plan!, membership, command.Index);
        return declared.Placements.IsEmpty ? state : state with { Groups = declared };
    }

    private static ReplicaVotingRecord DecodeVoting(in FollowerLogEntry entry)
    {
        return ReplicaVotingRecordCodec.TryDecode(entry.PayloadSpan, out var voting) && voting.Index == entry.LogIndex && voting.Term == entry.Term
            ? voting
            : throw new InvalidDataException("Catalog log holds a malformed voting record.");
    }

    private static bool InitialGroupsReady(CatalogCheckpoint state, RangeCatalogCommand initial)
    {
        foreach (var owner in initial.Owners)
        {
            if (state.Groups?.HasProof(owner) != true)
                return false;
        }

        return true;
    }

    private static CatalogCheckpoint MarkReady(CatalogCheckpoint state, CatalogMembership membership, CatalogLogCommand command) =>
        state.Groups is { } groups ? state with { Groups = groups.MarkReady(command.Proof!, membership, command.Index) } : state;

    private static CatalogCheckpoint PublishGenesis(CatalogCheckpoint? state, CatalogGenesisFile genesis, CatalogLogCommand command) => state?.Membership != null
        ? state
        : new CatalogCheckpoint(command.ClusterId, command.Index, CatalogMembership.Bootstrap(genesis.Manifest, command.Index))
        {
            Ranges = state?.Ranges,
        };

    private static CatalogCheckpoint Reduce(CatalogCheckpoint? state, CatalogGenesisFile genesis, in FollowerLogEntry entry, bool rangeFormat)
    {
        if (state != null && state.Ranges != null != rangeFormat)
            throw new InvalidDataException("A committed catalog cannot change format.");

        if (ReplicaVotingRecordCodec.HasMarker(entry.PayloadSpan))
            return ApplyVoting(state, genesis.Manifest, in entry);
        if (ReplicaEntryPolicy.IsLeaderNoop(in entry))
            return state ?? new CatalogCheckpoint(genesis.Manifest.ClusterId, entry.LogIndex, null);

        var command = CatalogLogCodec.Decode(in entry);
        if (rangeFormat && state?.Ranges is { Revision: 0 } && command.ClusterId == genesis.Manifest.ClusterId && command.Version == CatalogLogCommand.RangeVersion &&
            command.HasShape() && (command.Operation == CatalogOperation.AssignLearner || (command.Operation is CatalogOperation.DeclareGroup or CatalogOperation.Range &&
                                                                                           !RangeGroupAdmission.MatchesInitial(genesis.Manifest, command))))
            return state;

        var version = rangeFormat ? CatalogLogCommand.RangeVersion : CatalogLogCommand.CurrentVersion;
        return command.Version == version && command.ClusterId == genesis.Manifest.ClusterId && command.HasShape()
            ? ApplyCatalogCommand(state, genesis, command)
            : throw new InvalidDataException("Catalog command targets a different cluster or has an invalid shape.");
    }

    private static void ValidateRetainedVoters(CatalogMetadataVoting? previous, GenesisManifest genesis, ReplicaVotingRecord voting, string leaving)
    {
        if (previous != null)
        {
            foreach (var voter in previous.Voters)
            {
                if (!string.Equals(voter, leaving, StringComparison.Ordinal) && !voting.CanVoteInNewConfiguration(voter))
                    throw new InvalidDataException("Committed metadata voting omitted a retained voter.");
            }
        }
        else
        {
            foreach (var voter in genesis.Voters)
            {
                if (!string.Equals(voter.NodeId, leaving, StringComparison.Ordinal) && !voting.CanVoteInNewConfiguration(voter.NodeId))
                    throw new InvalidDataException("Committed metadata voting omitted a retained voter.");
            }
        }
    }

    private static CatalogCheckpoint ApplyManual(CatalogCheckpoint state, CatalogLogCommand command)
    {
        var next = command.Evaluation?.Apply(state, command.Index, command.Term) ?? command.Intent!.Apply(state, command.Index);
        var admission = command.Evaluation is { Accepted: 0 } || command.Intent is { Complete: false };
        return !admission || ReferenceEquals(state, next) || CatalogCheckpointStore.HasManualCapacity(next) ? next : state;
    }
}
