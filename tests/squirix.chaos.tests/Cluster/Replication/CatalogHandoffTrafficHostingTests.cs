using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.ChaosTests.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks traffic, receipts, and retry behavior during a range handoff.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogHandoffTrafficHostingTests : NodeIntegrationTestBase
{
    /// <summary>Use real encoded values and receipts to locate the first byte-limited frontier.</summary>
    /// <param name="payloadKiB">Encoded entry payload size before framing and receipts.</param>
    /// <param name="expected">Exact number of tuples in the first batch.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(1024, 6)]
    [Arguments(1000, 7)]
    [Timeout(90_000)]
    public Task RangePlannerBoundsEncodedValues(int payloadKiB, int expected, CancellationToken token) => TrafficScenarios.PlanAsync(payloadKiB, expected, token);

    /// <summary>Checks register continuity and fencing across both geometry transitions on live voters.</summary>
    /// <param name="replicas">Number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task SplitAndMergeFenceRegisters(int replicas, CancellationToken token) => TrafficScenarios.GeometryAsync(replicas, token);
}
