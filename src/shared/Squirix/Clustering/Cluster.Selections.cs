using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

public sealed partial class Cluster
{
    /// <summary>Reads one data group through a fresh catalog quorum barrier.</summary>
    /// <param name="groupId">The data group identifier.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The group or the reason it is unavailable.</returns>
    public Task<GroupResult> GetGroupAsync(Guid groupId, CancellationToken cancellationToken = default) =>
        ReadGroupAsync(groupId, cancellationToken);

    /// <summary>Reads the metadata group through a fresh catalog quorum barrier.</summary>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The metadata group or the reason it is unavailable.</returns>
    public Task<GroupResult> GetMetadataGroupAsync(CancellationToken cancellationToken = default) =>
        ReadGroupAsync(null, cancellationToken);

    /// <summary>Removes the selected volume without retargeting its replacement.</summary>
    /// <param name="member">An admission from an earlier read.</param>
    /// <param name="cancellationToken">Stops waiting for retirement.</param>
    /// <returns>The recorded outcome.</returns>
    public Task<CommandResult> RemoveNodeAsync(Member member, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(member);
        return RemoveNodeAsync(new RemoveNodeRequest { ClusterId = member.ClusterId, NodeId = member.NodeId, Incarnation = member.Incarnation }, cancellationToken);
    }

    /// <summary>Resolves an admitted name once and removes the selected volume.</summary>
    /// <param name="nodeId">The member identifier.</param>
    /// <param name="cancellationToken">Stops waiting for retirement.</param>
    /// <returns>The recorded outcome.</returns>
    public async Task<CommandResult> RemoveNodeAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        var read = await GetNodeAsync(nodeId, cancellationToken).ConfigureAwait(false);
        return read.IsSuccess ? await RemoveNodeAsync(read.Member, cancellationToken).ConfigureAwait(false) : Refused(read.Status);
    }

    /// <summary>Evaluates the current policy and follows any proposed action.</summary>
    /// <param name="cancellationToken">Stops waiting for a decision.</param>
    /// <returns>The evaluation or the resulting action.</returns>
    public async Task<CommandResult> RebalanceAsync(CancellationToken cancellationToken = default)
    {
        var read = await GetPlacementAsync(cancellationToken).ConfigureAwait(false);
        if (!read.IsSuccess)
            return Refused(read.Status);

        var request = new RebalanceRequest
        {
            ClusterId = read.Policy.ClusterId,
            ExpectedCatalogRevision = read.Policy.CatalogRevision,
            ExpectedPolicyRevision = read.Policy.PolicyRevision,
        };
        return await RebalanceAsync(request, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Pauses placement at the current confirmed revision.</summary>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The change or the reason for refusal.</returns>
    public Task<CommandResult> PauseRebalancingAsync(CancellationToken cancellationToken = default) => SetPausedAsync(true, cancellationToken);

    /// <summary>Resumes placement at the current confirmed revision.</summary>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The change or the reason for refusal.</returns>
    public Task<CommandResult> ResumeRebalancingAsync(CancellationToken cancellationToken = default) => SetPausedAsync(false, cancellationToken);

    /// <summary>Applies edited settings using the original read revisions.</summary>
    /// <param name="policy">The detached policy including the original revision.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The recorded policy change.</returns>
    public Task<CommandResult> SetPlacementPolicyAsync(PlacementPolicy policy, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        return SetPlacementPolicyAsync(policy.ToRequest(), cancellationToken);
    }

    /// <summary>Expands placement into the selected data group.</summary>
    /// <param name="group">The target group and original revision.</param>
    /// <param name="cancellationToken">Stops waiting for expansion.</param>
    /// <returns>The recorded outcome.</returns>
    public Task<CommandResult> ExpandAsync(ReplicaGroup group, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(group);
        var request = new ExpandRequest
        {
            ClusterId = group.ClusterId,
            TargetGroupId = group.GroupId.GetValueOrDefault(),
            ExpectedCatalogRevision = group.CatalogRevision,
            ExpectedPolicyRevision = group.PolicyRevision,
        };
        return ExpandAsync(request, cancellationToken);
    }

    /// <summary>Requests a leadership transfer using the selected group term and voter configuration.</summary>
    /// <param name="group">A data group with a committed voting configuration.</param>
    /// <param name="target">The exact voter volume to elect.</param>
    /// <param name="cancellationToken">Stops waiting for the election.</param>
    /// <returns>The election outcome.</returns>
    public Task<CommandResult> TransferLeadershipAsync(ReplicaGroup group, Member target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(target);
        if (group.ClusterId != target.ClusterId)
            return Task.FromResult(new CommandResult(CommandCode.ClusterIdMismatch));
        if (group.GroupId is not { } id || group.VotingConfigurationIndex is not { } index)
            return Task.FromResult(new CommandResult(CommandCode.InvalidIdentity));

        var request = new TransferLeadershipRequest
        {
            ClusterId = group.ClusterId,
            GroupId = id,
            ExpectedTerm = group.LocalReplica?.CurrentTerm,
            ExpectedVotingConfigurationIndex = index,
            Target = target.ToReference(),
        };
        return TransferLeadershipAsync(request, cancellationToken);
    }

    /// <summary>Moves one replica between selected volumes without refreshing the assignment.</summary>
    /// <param name="group">The selected data group.</param>
    /// <param name="source">The voter to replace.</param>
    /// <param name="target">The admitted replacement.</param>
    /// <param name="cancellationToken">Stops waiting for promotion.</param>
    /// <returns>The recorded outcome.</returns>
    public Task<CommandResult> MoveReplicaAsync(ReplicaGroup group, Member source, Member target, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(group);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(target);
        if (group.ClusterId != source.ClusterId || group.ClusterId != target.ClusterId)
            return Task.FromResult(new CommandResult(CommandCode.ClusterIdMismatch));
        if (group.GroupId is not { } id)
            return Task.FromResult(new CommandResult(CommandCode.InvalidIdentity));

        if (target.AdmissionId is not { } admissionId)
            return Task.FromResult(new CommandResult(CommandCode.InvalidAdmission));

        var request = new MoveReplicaRequest
        {
            ClusterId = group.ClusterId,
            GroupId = id,
            ExpectedCatalogRevision = group.CatalogRevision,
            AdmissionId = admissionId,
            Target = target.ToReference(),
            ReplacedVoter = source.ToReference(),
        };
        return MoveReplicaAsync(request, cancellationToken);
    }

    /// <summary>Declares a group using selected admissions from a single cluster.</summary>
    /// <param name="preferredLeader">A selected voter.</param>
    /// <param name="voters">The original voter volumes including the preferred leader.</param>
    /// <param name="cancellationToken">Stops waiting for readiness.</param>
    /// <returns>The declaration outcome.</returns>
    public Task<CommandResult> CreateGroupAsync(Member preferredLeader, IReadOnlyList<Member> voters, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(preferredLeader);
        ArgumentNullException.ThrowIfNull(voters);
        if (voters.Count is < 3 or > 5)
            return Task.FromResult(new CommandResult(CommandCode.InvalidRequest));

        var selected = ImmutableArray.CreateBuilder<NodeReference>(voters.Count);
        var found = false;
        for (var i = 0; i < voters.Count; i++)
        {
            var voter = voters[i];
            if (voter.ClusterId != preferredLeader.ClusterId)
                return Task.FromResult(new CommandResult(CommandCode.ClusterIdMismatch));

            found |= voter.Incarnation == preferredLeader.Incarnation && string.Equals(voter.NodeId, preferredLeader.NodeId, StringComparison.Ordinal);
            selected.Add(voter.ToReference());
        }

        if (!found)
            return Task.FromResult(new CommandResult(CommandCode.InvalidIdentity));

        var request = new CreateGroupRequest
        {
            ClusterId = preferredLeader.ClusterId,
            PreferredLeaderId = preferredLeader.NodeId,
            Voters = selected.MoveToImmutable(),
        };
        return CreateGroupAsync(request, cancellationToken);
    }

    /// <summary>Submits the edited limits for the original placement admission.</summary>
    /// <param name="limits">Limits for a joined node that has not been enrolled yet.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    /// <returns>The recorded enrollment or the reason for refusal.</returns>
    public Task<CommandResult> EnrollNodeAsync(NodeLimits limits, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(limits);
        return limits.AdmissionId == null
            ? Task.FromResult(new CommandResult(CommandCode.InvalidAdmission))
            : EnrollNodeAsync(limits.ToRequest(), cancellationToken);
    }

    /// <summary>Updates limits of an enrolled node at the original catalog revision. Reload after an uncertain result.</summary>
    /// <param name="limits">Edited limits from a confirmed read. Keep the node identity, physical host and failure domain unchanged.</param>
    /// <param name="cancellationToken">Cancels the request without revoking an already committed edit.</param>
    /// <returns>The committed change revision or the reason for refusal.</returns>
    public Task<CommandResult> SetNodeLimitsAsync(NodeLimits limits, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(limits);
        return !limits.IsEnrolled
            ? Task.FromResult(new CommandResult(CommandCode.InvalidAdmission))
#if SQUIRIX_SERVER
            : UpdateBudgetAsync(limits.ToRequest(), cancellationToken);
#else
            : CommandAsync(ClusterMethod.SetNodeLimits, limits.ToRequest(), cancellationToken);
#endif
    }

    private static CommandResult Refused(ReadStatus status) => new(status switch
    {
        ReadStatus.DynamicClusterDisabled => CommandCode.DynamicClusterDisabled,
        ReadStatus.NotCatalogLeader => CommandCode.NotCatalogLeader,
        ReadStatus.QuorumUnavailable => CommandCode.QuorumUnavailable,
        ReadStatus.NotFound => CommandCode.InvalidIdentity,
        _ => CommandCode.CatalogNotReady,
    });

    private async Task<CommandResult> SetPausedAsync(bool paused, CancellationToken token)
    {
        var read = await GetPlacementAsync(token).ConfigureAwait(false);
        if (!read.IsSuccess)
            return Refused(read.Status);

        var revision = new PlacementRevision
        {
            ClusterId = read.Policy.ClusterId,
            ExpectedCatalogRevision = read.Policy.CatalogRevision,
            ExpectedPolicyRevision = read.Policy.PolicyRevision,
        };
        return paused
            ? await PauseRebalancingAsync(revision, token).ConfigureAwait(false)
            : await ResumeRebalancingAsync(revision, token).ConfigureAwait(false);
    }
}
