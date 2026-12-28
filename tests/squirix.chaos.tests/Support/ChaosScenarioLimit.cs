using System;
using TUnit.Core.Interfaces;

namespace Squirix.ChaosTests.Support;

/// <summary>Bounds concurrent fault scenarios sharing the test process and its host resources.</summary>
public sealed class ChaosScenarioLimit : IParallelLimit
{
    /// <summary>Six RF3/RF5 scenarios can already host up to thirty servers sharing one GC and thread pool.</summary>
    private const int MaxConcurrentScenarios = 6;

    /// <inheritdoc />
    public int Limit => Math.Min(Environment.ProcessorCount, MaxConcurrentScenarios);
}
