using System;
using Squirix.Server.Attributes;
using TUnit.Core.Interfaces;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Runs at most two isolated catalog clusters at once across all hosting fixtures.</summary>
[Immutable]
public sealed class CatalogHostingLimit : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => Math.Min(2, Environment.ProcessorCount);
}
