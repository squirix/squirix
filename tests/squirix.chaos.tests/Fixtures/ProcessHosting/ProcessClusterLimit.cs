extern alias Sdk;

using System;
using Sdk::Squirix.Attributes;
using TUnit.Core.Interfaces;

namespace Squirix.ChaosTests.Fixtures.ProcessHosting;

/// <summary>Each test runs up to six server processes alongside the SDK workload and Raft elections.</summary>
[Immutable]
public sealed class ProcessClusterLimit : IParallelLimit
{
    /// <inheritdoc />
    public int Limit => Math.Max(1, Environment.ProcessorCount / 2);
}
