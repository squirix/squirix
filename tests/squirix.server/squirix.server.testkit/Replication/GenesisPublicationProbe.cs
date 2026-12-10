using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Replication;

namespace Squirix.Server.TestKit.Replication;

/// <summary>Observes the durable genesis state of a child process without modifying its volume.</summary>
internal static class GenesisPublicationProbe
{
    internal static async Task<(Guid Cluster, ulong Revision, bool Membership, bool Slots)> InspectAsync(string directory, CancellationToken token)
    {
        var checkpoint = await new CatalogCheckpointStore(directory).ReadAsync(token).ConfigureAwait(false);
        return checkpoint == null
            ? default
            : (checkpoint.ClusterId, checkpoint.Revision, checkpoint.Membership != null, checkpoint.Slots != null);
    }
}
