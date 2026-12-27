using System;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>An opaque in-process position. It retains neither the checkpoint nor the server.</summary>
public sealed class ClusterContinuation
{
    internal ClusterContinuation(Guid clusterId, ulong revision, ClusterCollection collection, ClusterPageQuery query, int position)
    {
        ClusterId = clusterId;
        Revision = revision;
        Collection = collection;
        OwnerGroupId = query.OwnerGroupId;
        Confirmed = query.RequireCatalogQuorum;
        Position = position;
    }

    internal Guid ClusterId { get; }

    internal ulong Revision { get; }

    internal ClusterCollection Collection { get; }

    internal Guid? OwnerGroupId { get; }

    internal bool Confirmed { get; }

    internal int Position { get; }
}
