using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class Cluster
{
    /// <summary>Reads the member through a fresh catalog quorum barrier.</summary>
    /// <param name="nodeId">The admitted node identifier.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The member or the reason it is unavailable.</returns>
    public Task<NodeResult> GetNodeAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return ReadNodeAsync(nodeId, cancellationToken);
    }

    /// <summary>Reads the policy through a fresh catalog quorum barrier.</summary>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The policy or the reason it is unavailable.</returns>
    public async Task<PlacementResult> GetPlacementAsync(CancellationToken cancellationToken = default)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Details, null, true, new PageQuery { Confirmed = true }, cancellationToken).ConfigureAwait(false);
        return view.Status != ReadStatus.Success || view.Checkpoint == null
            ? new PlacementResult(view.Status)
            : new PlacementResult(ReadStatus.Success, Placement.ProjectPolicy(view.Checkpoint));
    }

    /// <summary>Reads the host through a fresh catalog quorum barrier.</summary>
    /// <param name="nodeId">The admitted node identifier.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The host or the reason it is unavailable.</returns>
    public Task<PlacementHostResult> GetPlacementHostAsync(string nodeId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return ReadPlacementHostAsync(nodeId, cancellationToken);
    }

    private async Task<NodeResult> ReadNodeAsync(string nodeId, CancellationToken cancellationToken)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Details, null, true, new PageQuery { Confirmed = true }, cancellationToken).ConfigureAwait(false);
        if (view.Status != ReadStatus.Success || view.Checkpoint == null)
            return new NodeResult(view.Status);

        var state = view.Checkpoint;
        return state.Membership?.FindAdmission(nodeId) is not { } member || state.Membership.IsRetired(nodeId)
            ? new NodeResult(ReadStatus.NotFound)
            : new NodeResult(ReadStatus.Success, ClusterTopologyReader.ReadMember(member, state));
    }

    private async Task<PlacementHostResult> ReadPlacementHostAsync(string nodeId, CancellationToken cancellationToken)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Details, null, true, new PageQuery { Confirmed = true }, cancellationToken).ConfigureAwait(false);
        if (view.Status != ReadStatus.Success || view.Checkpoint == null)
            return new PlacementHostResult(view.Status);

        var state = view.Checkpoint;
        if (state.Ranges?.Metadata.Budget == null)
            return new PlacementHostResult(ReadStatus.CatalogNotReady);

        var admission = state.Membership?.FindAdmission(nodeId);
        return admission == null || admission.OperationId == Guid.Empty || state.Membership!.IsRetired(nodeId)
            ? new PlacementHostResult(ReadStatus.NotFound)
            : new PlacementHostResult(ReadStatus.Success, new PlacementHost(state, nodeId));
    }

    private async Task<GroupResult> ReadGroupAsync(Guid? groupId, CancellationToken cancellationToken)
    {
        var view = await this.ReadViewAsync(ClusterCollection.Group, null, true, new PageQuery { Confirmed = true, GroupId = groupId }, cancellationToken).ConfigureAwait(false);
        if (view.Status != ReadStatus.Success)
            return new GroupResult(view.Status);

        var group = view.Groups is { Count: > 0 } groups ? groups[0] : null;
        return new GroupResult(group == null ? ReadStatus.NotFound : ReadStatus.Success, group);
    }
}
