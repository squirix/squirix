using System;
using System.IO;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Applies one committed metadata record to the current immutable catalog view.</summary>
internal static class CatalogLogApply
{
    internal static CatalogCheckpoint? Apply(CatalogCheckpoint? state, CatalogGenesisFile genesis, in FollowerLogEntry entry)
    {
        if (IsRaftControl(in entry))
            return state ?? new CatalogCheckpoint(genesis.Manifest.ClusterId, entry.LogIndex, null, null);

        var command = CatalogLogCodec.Decode(in entry);
        return command.ClusterId == genesis.Manifest.ClusterId && command.HasShape()
            ? ApplyCatalogCommand(state, genesis, command)
            : throw new InvalidDataException("Catalog command targets a different cluster or has an invalid shape.");
    }

    private static CatalogCheckpoint ApplyCatalogCommand(CatalogCheckpoint? state, CatalogGenesisFile genesis, CatalogLogCommand command) =>
        command.Operation == CatalogOperation.Genesis
            ? ApplyGenesis(state, genesis, command)
            : ApplyMutation(state, command);

    private static CatalogCheckpoint ApplyMutation(CatalogCheckpoint? state, CatalogLogCommand command) =>
        state?.Membership is { } membership
            ? command.Operation switch
            {
                CatalogOperation.Admit => ApplyAdmission(state, membership, command),
                CatalogOperation.DeclareGroup => DeclareGroup(state, membership, command),
                CatalogOperation.GroupReady => MarkReady(state, membership, command),
                CatalogOperation.PublishSlots => PublishSlots(state, command),
                CatalogOperation.AssignLearner when CatalogTransferLedger.Uses(state.Transfers, command.Learner!.GroupId) => state,
                CatalogOperation.AssignLearner => state with { Groups = state.Groups?.AssignLearner(command.Learner, membership, command.Index) },
                CatalogOperation.LearnerReady => state with { Groups = state.Groups?.RecordLearnerProof(command.LearnerProof!, membership, command.Index) },
                CatalogOperation.LearnerPromoted => state with { Groups = state.Groups?.RecordLearnerPromotion(command.LearnerPromotion!, membership, command.Index) },
                CatalogOperation.Transfer => CatalogTransferLedger.Apply(state, command.Transfer!, command.Index),
                _ => throw new InvalidDataException("Catalog command kind is unsupported here."),
            }
            : throw new InvalidDataException("Catalog mutation precedes genesis.");

    private static CatalogCheckpoint ApplyAdmission(CatalogCheckpoint state, CatalogMembership membership, CatalogLogCommand command)
    {
        var (updated, _) = membership.ApplyAdmission(command.Join!, command.AuthenticatedNode!, command.Index);
        return state with { Membership = updated };
    }

    private static CatalogCheckpoint ApplyGenesis(CatalogCheckpoint? state, CatalogGenesisFile genesis, CatalogLogCommand command) =>
        string.Equals(command.GenesisDigest, genesis.Digest, StringComparison.Ordinal)
            ? PublishGenesis(state, genesis, command)
            : throw new InvalidDataException("Catalog genesis command conflicts with the durable manifest.");

    private static CatalogCheckpoint PublishGenesis(CatalogCheckpoint? state, CatalogGenesisFile genesis, CatalogLogCommand command) =>
        state?.Membership != null
            ? state
            : new CatalogCheckpoint(command.ClusterId, command.Index, null, CatalogMembership.Bootstrap(genesis.Manifest, command.Index));

    private static CatalogCheckpoint DeclareGroup(CatalogCheckpoint state, CatalogMembership membership, CatalogLogCommand command)
    {
        var groups = state.Groups ?? new CatalogGroupDirectory([], membership, command.Index);
        var declared = groups.Declare(command.Plan!, membership, command.Index);
        return declared.Placements.IsEmpty ? state : state with { Groups = declared };
    }

    private static CatalogCheckpoint MarkReady(CatalogCheckpoint state, CatalogMembership membership, CatalogLogCommand command) =>
        state.Groups is { } groups ? state with { Groups = groups.MarkReady(command.Proof!, membership, command.Index) } : state;

    private static CatalogCheckpoint PublishSlots(CatalogCheckpoint state, CatalogLogCommand command) =>
        state.Slots == null && state.Groups is { } groups
            ? state with { Slots = groups.CreateInitialMap(command.InitialOwners, command.Index) }
            : state;

    private static bool IsRaftControl(in FollowerLogEntry entry)
    {
        var payload = entry.PayloadSpan;
        var index = entry.LogIndex;
        var term = entry.Term;
        return ReplicaVotingRecordCodec.HasMarker(payload) switch
        {
            true when ReplicaVotingRecordCodec.TryDecode(payload, out var voting) && voting.Index == index && voting.Term == term => true,
            true => throw new InvalidDataException("Catalog log holds a malformed voting record."),
            false => ReplicaEntryPolicy.IsLeaderNoop(in entry),
        };
    }
}
