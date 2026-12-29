using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Projects a single checkpoint without consulting remote members or exposing mutable runtime state.</summary>
internal static partial class ClusterTopologyReader
{
    internal static async Task<Topology> ReadAsync(
        CatalogHostState catalog,
        CatalogCheckpoint? state,
        ReplicaGroupRegistry registry,
        TimeProvider clock,
        CancellationToken token)
    {
        var nodes = ImmutableArray.CreateBuilder<Member>();
        var groups = ImmutableArray.CreateBuilder<ReplicaGroup>();
        ReplicaGroup? metadata = null;
        if (state?.Membership is { } members)
        {
            AddNodes(nodes, state, members, token);
            var reader = new Samples(registry, clock, catalog, state);
            metadata = await reader.ReadGroupAsync(null, catalog.Manifest, token).ConfigureAwait(false);
            if (state.Groups != null)
            {
                foreach (var placement in state.Groups.Placements)
                {
                    token.ThrowIfCancellationRequested();
                    if (!RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId))
                        groups.Add(await reader.ReadGroupAsync(placement, catalog.Manifest, token).ConfigureAwait(false));
                }
            }
        }

        nodes.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId));
        groups.Sort(static (left, right) => Nullable.Compare(left.GroupId, right.GroupId));
        return new Topology
        {
            ClusterId = catalog.Manifest.ClusterId,
            ReportingNodeId = catalog.LocalNodeId,
            ReportingNodeIncarnation = catalog.LocalIncarnation,
            ReplicaCount = catalog.Manifest.DataReplicaCount,
            CatalogRevision = state?.Membership == null ? null : state.Revision,
            RangeMapRevision = state?.Ranges is { Revision: > 0 } map ? map.Revision : null,
            MetadataGroup = metadata,
            Members = nodes.ToImmutable(),
            DataGroups = groups.ToImmutable(),
            Ranges = ReadRanges(state?.Ranges?.Routes ?? [], token),
            HasRangeOverlays = state?.Ranges?.Metadata.Overlays.IsEmpty == false,
        };
    }

    internal static ImmutableArray<KeyRange> ReadRanges(ImmutableArray<RangeRoute> routes, CancellationToken token)
    {
        if (routes.IsDefaultOrEmpty)
            return [];

        var ranges = ImmutableArray.CreateBuilder<KeyRange>(routes.Length);
        foreach (var route in routes)
        {
            token.ThrowIfCancellationRequested();
            ranges.Add(new KeyRange(in route));
        }

        return ranges.MoveToImmutable();
    }

    internal static Member ReadMember(CatalogAdmission member, CatalogCheckpoint state, ClusterObservations? observations = null) => new()
    {
        ClusterId = state.ClusterId,
        NodeId = member.Node.NodeId,
        Incarnation = member.Node.Incarnation,
        LastObservedAtUtc = observations?.LastObserved(member.Node.NodeId),
        AdmissionId = member.OperationId == Guid.Empty ? null : member.OperationId,
        IsDraining = string.Equals(member.Node.NodeId, state.Ranges?.Metadata.Removal?.Request.NodeId, StringComparison.Ordinal),
    };

    private static void AddNodes(ImmutableArray<Member>.Builder nodes, CatalogCheckpoint state, CatalogMembership members, CancellationToken token)
    {
        foreach (var member in members.Admissions)
        {
            token.ThrowIfCancellationRequested();
            if (members.IsRetired(member.Node.NodeId))
                continue;

            nodes.Add(ReadMember(member, state));
        }
    }

    private sealed class Samples
    {
        private readonly CatalogHostState _catalog;
        private readonly TimeProvider _clock;
        private readonly string _local;
        private readonly ReplicaGroupRegistry _registry;
        private readonly CatalogCheckpoint _state;

        internal Samples(ReplicaGroupRegistry registry, TimeProvider clock, CatalogHostState catalog, CatalogCheckpoint state)
        {
            _registry = registry;
            _clock = clock;
            _catalog = catalog;
            _local = catalog.LocalNodeId;
            _state = state;
        }

        internal static ImmutableArray<string> Voters(ReplicaVotingRecord record, ulong mask)
        {
            var result = ImmutableArray.CreateBuilder<string>();
            for (var i = 0; i < record.Members.Length; i++)
            {
                if ((mask & (1UL << i)) != 0)
                    result.Add(record.Members[i]);
            }

            return result.ToImmutable();
        }

        internal static bool Matches(
            CatalogGroupPlacement placement,
            ReplicaVotingRecord record,
            ImmutableArray<string> voters,
            ImmutableArray<string> outgoing,
            ImmutableArray<string> incoming)
        {
            var promotion = placement.EffectivePromotion;
            var index = promotion?.ConfigurationIndex ?? placement.Proof!.ConfigurationIndex;
            if (outgoing.Length != voters.Length || incoming.Length != voters.Length)
                return false;

            if (!record.IsJoint)
            {
                if (record.Index != index || (promotion != null && record.Term != promotion.ConfigurationTerm))
                    return false;
            }
            else if (record.Index <= index || placement.Learner is not { Promotion: null, Proof: not null } learner ||
                     !incoming.AsSpan().Contains(learner.Plan.CandidateNodeId) || incoming.AsSpan().Contains(learner.Plan.ReplacedNodeId))
            {
                return false;
            }

            foreach (var voter in voters)
            {
                if (!outgoing.AsSpan().Contains(voter) || (!incoming.AsSpan().Contains(voter) && !string.Equals(voter, placement.Learner?.Plan.ReplacedNodeId, StringComparison.Ordinal)))
                    return false;
            }

            return true;
        }

        internal async Task<ReplicaGroup> ReadGroupAsync(CatalogGroupPlacement? placement, GenesisManifest manifest, CancellationToken token)
        {
            var voters = placement?.EffectiveVoters ?? _state.MetadataVoting?.Voters ?? [manifest.Voters[0].NodeId, manifest.Voters[1].NodeId, manifest.Voters[2].NodeId];
            var learner = placement == null ? CatalogMetadataLearners.Pending(_state.MetadataLearners) : placement.Learner;
            var candidate = learner is { Promotion: null } ? learner.Plan.CandidateNodeId : null;
            var index = placement == null ? _state.MetadataVoting?.Index ?? 1UL : placement.EffectivePromotion?.ConfigurationIndex ?? placement.Proof?.ConfigurationIndex;
            var id = placement?.StorageId ?? CatalogLogCommand.GroupId;
            var local = voters.AsSpan().Contains(_local) || string.Equals(candidate, _local, StringComparison.Ordinal);
            return new ReplicaGroup
            {
                ClusterId = _state.ClusterId,
                CatalogRevision = _state.Revision,
                PolicyRevision = _state.Ranges?.Metadata.Policy.Revision ?? 0,
                GroupId = placement?.Plan.GroupId,
                VotingConfigurationIndex = index,
                VoterIds = [.. voters.AsSpan()],
                LearnerId = candidate != null && !voters.AsSpan().Contains(candidate) ? candidate : null,
                IsDraining = placement != null && RangeGroupLifecycle.IsDraining(_state, placement.Plan.GroupId),
                LocalReplica = local && index != null ? await SampleAsync(id, placement, voters, token).ConfigureAwait(false) : null,
            };
        }

        private async Task<ReplicaObservation?> SampleAsync(string id, CatalogGroupPlacement? placement, ImmutableArray<string> voters, CancellationToken token)
        {
            if (!_registry.TryGetLog(id, out var log) || !_registry.TryGetState(id, out var election))
                return null;

            FollowerLogStatus status;
            try
            {
                status = await log.GetStatusAsync(token).ConfigureAwait(false);
            }
            catch (ObjectDisposedException) when (!_registry.TryGetLog(id, out var current) || !ReferenceEquals(current, log))
            {
                return null;
            }

            if (status.VotingConfiguration is not { } record || record.Index > status.CommitIndex || status.Readiness != FollowerLogReadiness.Ready ||
                status.MemberState != GroupMemberState.Complete || !_registry.TryGetLog(id, out var active) || !ReferenceEquals(active, log) ||
                _catalog.ReadAppliedIndex(id, status.LastAppliedIndex, status.CommitIndex) is not { } applied)
                return null;

            var outgoing = Voters(record, record.Voting.OldVoters);
            var incoming = Voters(record, record.Voting.NewVoters);
            if (placement == null ? !CatalogVotingProjection.Matches(_state.MetadataVoting, record) : !Matches(placement, record, voters, outgoing, incoming))
                return null;

            var (route, quorum) = election.Voting.Observe(record);
            if (!route.Served || route.Term != status.CurrentTerm || route.HighestObservedTerm > route.Term || route.Term < placement?.Proof?.Term)
                return null;

            var hint = route.HasLeader && route.Known.Term == route.Term && record.CanVote(route.Known.NodeId);
            return new ReplicaObservation
            {
                ObservedAtUtc = _clock.GetUtcNow(),
                CurrentTerm = status.CurrentTerm,
                LastLogIndex = status.LastLogIndex,
                CommitIndex = status.CommitIndex,
                LastAppliedIndex = applied,
                ConfirmedLeaderId = quorum && record.CanVote(_local) ? _local : null,
                LeaderHintId = hint ? route.Known.NodeId : null,
                OutgoingVoterIds = outgoing,
                IncomingVoterIds = incoming,
            };
        }
    }
}
