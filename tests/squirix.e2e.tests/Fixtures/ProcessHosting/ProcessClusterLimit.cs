using System;
using Squirix.Attributes;
using TUnit.Core.Interfaces;

namespace Squirix.E2ETests.Fixtures.ProcessHosting;

/// <summary>Each test runs up to six server processes alongside the SDK workload and Raft elections.</summary>
[Immutable]
public sealed class ProcessClusterLimit : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => Math.Max(1, Environment.ProcessorCount / 2);
}
