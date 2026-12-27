using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal interface ICatalogEdit
{
    Guid ClusterId { get; }

    ClusterCommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command);
}
