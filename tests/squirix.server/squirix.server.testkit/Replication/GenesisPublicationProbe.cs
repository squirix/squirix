using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Replication;

namespace Squirix.Server.TestKit.Replication;

/// <summary>Prepares a range volume before startup and observes the child process's durable genesis state.</summary>
internal static class GenesisPublicationProbe
{
    internal static async Task<string> PrepareVolumeAsync(string root, Guid clusterId, CancellationToken token)
    {
        using var volume = await RangeVolume.OpenAsync(root, clusterId, token).ConfigureAwait(false);
        return volume.DataDirectory;
    }

    internal static async Task<string> DescribeAssignmentAsync(string directory, Guid group, CancellationToken token)
    {
        var checkpoint = await new CatalogCheckpointStore(directory, rangeFormat: true).ReadAsync(token).ConfigureAwait(false);
        var placement = checkpoint?.Groups?.FindPlacement(group);
        var learner = placement?.Learner;
        var metadata = checkpoint?.Ranges?.Metadata;
        return string.Create(CultureInfo.InvariantCulture,
            $"catalog={checkpoint?.Revision} expansion={metadata?.Expansion?.Completed} enabled={metadata?.Policy.Execution.Replica} pending={metadata?.Placement.Pending?.Id} learner={learner?.Revision} caughtUp={learner?.ProofRevision} promoted={learner?.PromotionRevision}");
    }

    internal static async Task<(Guid Cluster, ulong Revision, bool Membership, bool Published)> InspectAsync(string directory, CancellationToken token)
    {
        var checkpoint = await new CatalogCheckpointStore(directory, rangeFormat: true).ReadAsync(token).ConfigureAwait(false);
        return checkpoint == null
            ? default
            : (checkpoint.ClusterId, checkpoint.Revision, checkpoint.Membership != null, checkpoint.Ranges is { Revision: > 0 });
    }
}
