using System;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal interface ICatalogEdit
{
    Guid ClusterId { get; }

    CommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command);
}
