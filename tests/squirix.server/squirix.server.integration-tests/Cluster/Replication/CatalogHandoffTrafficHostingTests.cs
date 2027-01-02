using System.Threading;
using System.Threading.Tasks;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Core;
using TUnit.Core.Enums;
using static Squirix.Testing.ServerHosting.Cluster.Replication.Handoff.CatalogHandoffHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks traffic, receipts, and retry behavior during a range handoff.</summary>
[ExecutionPriority(Priority.High)]
[Category("CatalogHosting")]
public sealed class CatalogHandoffTrafficHostingTests : NodeIntegrationTestBase
{
    /// <summary>Check both protocols on a published prefix, frozen middle and writable suffix, then reverse the move.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task FrozenIntervalRefusesLiveTraffic(CancellationToken token) => TrafficScenarios.FrozenIntervalAsync(token);

    /// <summary>Change catalog leaders after the initial writes and before the first interval reservation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task FrozenIntervalAfterCatalogElection(CancellationToken token) => TrafficScenarios.FrozenIntervalAsync(token, true);

    /// <summary>A frozen prefix rejects Native and RESP while the remaining interval still accepts writes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task FrozenRangeRefusesLiveTraffic(CancellationToken token) => TrafficScenarios.FrozenRangeAsync(token);

    /// <summary>Keep conditional results, atomic deletes, isolated expiry and scan revisions across both ownership changes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task RangeTrafficSurvivesRoundTrip(CancellationToken token) => TrafficScenarios.RoundTripAsync(token);
}
