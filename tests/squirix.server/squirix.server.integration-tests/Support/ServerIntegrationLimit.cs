using System;
using TUnit.Core.Interfaces;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Limit simultaneous integration scenarios while retaining CPU-based scheduling on small runners.</summary>
public sealed class ServerIntegrationLimit : IParallelLimit
{
    /// <summary>Six RF3/RF5 scenarios can already host up to thirty servers sharing one GC and thread pool.</summary>
    private const int MaxConcurrentScenarios = 6;

    /// <inheritdoc />
    public int Limit => Math.Min(Environment.ProcessorCount, MaxConcurrentScenarios);
}
