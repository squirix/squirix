using System;
using Squirix.Server.Attributes;
using TUnit.Core.Interfaces;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Shares a six-cluster budget across catalog and partition fixtures.</summary>
[Immutable]
public sealed class CatalogHostingLimit : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => Math.Min(6, Environment.ProcessorCount);
}
