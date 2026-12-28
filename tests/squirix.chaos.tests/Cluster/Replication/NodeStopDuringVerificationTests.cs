using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>
/// Smoke test, not a deterministic reproduction of the handshake race: a restarted group owner probes its followers right away; stopping it while those probes are still in their TLS
/// handshakes must end the
/// outbound handshakes before the node frees its certificate material, so the stop returns and the process survives.
/// </summary>
public sealed class NodeStopDuringVerificationTests : NodeIntegrationTestBase
{
    private const string CacheName = "node-stop-verification";
    private const int Iterations = 3;
    private const int MaterialLeakedEventId = 5005;
    private const string OwnerId = "node-a";
    private const string SurvivorId = "node-b";

    /// <summary>Stopping the owner immediately after each restart, with the replica probes mid-handshake, returns every time and leaves the rest of the cluster writable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [ExecutionPriority(Priority.High)]
    public async Task StopWhileProbesHandshakeReturns(CancellationToken cancellationToken)
    {
        const string scope = "node-stop-verification";
        using var recorder = new RecordingLoggerProvider();
        await using var cluster = await StartClusterAsync(OwnerId, SurvivorId, "node-c", Options(scope, true, recorder), cancellationToken);
        await ReplicaGroupFollowers.AwaitVerifiedAsync(cluster[OwnerId], cancellationToken);

        for (var i = 0; i < Iterations; i++)
        {
            _ = await cluster.RestartNodeAsync(OwnerId, Options(scope, false, recorder), cancellationToken);
            await cluster.StopNodeAsync(OwnerId);
        }

        _ = await cluster.StartNodeAsync(OwnerId, Options(scope, false, recorder), cancellationToken);
        var survivor = cluster[SurvivorId];
        await ReplicaGroupFollowers.AwaitVerifiedAsync(survivor, cancellationToken);
        var key = survivor.FindKeyOwnedBy(CacheName, SurvivorId);
        var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("after-stops"), Version = 1 };

        await survivor.GetCache<StoredValue>(CacheName).SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(CacheName, key), entry, cancellationToken);

        var stored = await survivor.GetCache<StoredValue>(CacheName).GetEntryAsync(new CacheKey(CacheName, key), cancellationToken);
        _ = await Assert.That(StoredValueProbe.Text(stored?.Value)).IsEqualTo("after-stops").Because("The cluster must stay writable after the owner was stopped mid-handshake.");
        _ = await Assert.That(recorder.Find(MaterialLeakedEventId)).IsNull().Because("Every outbound connection must have closed within the shutdown budget.");
    }

    private static IntegrationStartOptions Options(string scope, bool clean, RecordingLoggerProvider recorder) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        CleanTestDir = clean,
        ExtraScope = scope,
        ServicesConfigure = recorder.Register,
    };
}
