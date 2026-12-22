using System;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Runs handoff steps only for authenticated catalog voters and the locally committed exact interval.</summary>
internal sealed partial class CatalogHandoffParticipant : IRangeHandoffHandler, IDisposable
{
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;

    internal CatalogHandoffParticipant(
        CatalogHostState catalog, ReplicaGroupCommitters committers)
    {
        _catalog = catalog;
        _committers = committers;
    }
}
