using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;
using TUnit.Core;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Range handoff under group-specific leader isolation.</summary>
public sealed class HeldRangeTests
{
    /// <summary>Hold a split or merge successor while its sibling completes and selected leaders change.</summary>
    /// <param name="replicas">Number of data voters.</param>
    /// <param name="merged">Whether each interval must be a merge successor.</param>
    /// <param name="role">Which groups lose contact with their current leaders.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3, false, "source")]
    [Arguments(3, false, "target")]
    [Arguments(3, false, "catalog")]
    [Arguments(3, false, "together")]
    [Arguments(3, true, "source")]
    [Arguments(3, true, "target")]
    [Arguments(3, true, "catalog")]
    [Arguments(3, true, "together")]
    [Arguments(5, false, "source")]
    [Arguments(5, false, "target")]
    [Arguments(5, false, "catalog")]
    [Arguments(5, false, "together")]
    [Arguments(5, true, "source")]
    [Arguments(5, true, "target")]
    [Arguments(5, true, "catalog")]
    [Arguments(5, true, "together")]
    [Timeout(300_000)]
    public Task HeldRangeSurvivesSelectedElection(int replicas, bool merged, string role, CancellationToken token) =>
        CatalogHandoffHost.RunHeldRangeAsync(replicas, merged, role, token);
}
