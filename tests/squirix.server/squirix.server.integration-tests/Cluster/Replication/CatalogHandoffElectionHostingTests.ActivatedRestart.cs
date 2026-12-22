using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Restarts every voter after target activation but before the catalog publishes the new owner.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartBeforeActivationPublication(CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: 5, restart: RestartPoint.Activated);

    /// <summary>Recovers an acknowledged target write when every voter restarts before source retirement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task RestartWithPublishedCleanup(CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: 5, restart: RestartPoint.Published);

    private static partial class FullRestart
    {
        internal static partial class RangeRestart
        {
            internal static async Task ActivatedAsync(
                (ServerApplication App, Uri Address)[] hosts, CursorHosts control, RestartPoint restart, CancellationToken token)
            {
                var (metadata, target, id) = await DecideAsync(hosts, true, token);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var before = catalog.Current!;
                var prior = Decision(before);
                var source = await FindLeaderAsync(hosts, id.Parent.Owner.ToString("N"), null, token);
                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Activated, token);
                var activation = await RangeHandoffDriver.ReadLocalAsync(target.Committer, id.Target, id, token);
                _ = await Assert.That(activation?.Step).IsEqualTo(RangeTransferStep.Activate);
                var position = activation!.Position;
                _ = await Assert.That(position.Follows(prior.Ready!.Value)).IsTrue();
                _ = await Assert.That(position.Term).IsEqualTo(target.Term);
                _ = await Assert.That(activation.Decision).IsEqualTo(new HandoffLogPosition(prior.Decision, prior.DecisionTerm));
                _ = await Assert.That(target.Committer.Registry.TryGetLog(source.Committer.GroupId, out var sourceLog)).IsTrue();
                _ = await Assert.That((await sourceLog!.GetStatusAsync(token)).LastAppliedIndex).IsGreaterThanOrEqualTo(prior.Barrier!.Value.Index);
                _ = await Assert.That(Resolve(catalog.Current!, Primary).Parent).IsEqualTo(id.Parent);
                _ = await Assert.That(Decision(catalog.Current!)).IsEqualTo(prior);
                var epoch = id.Parent.Epoch;
                foreach (var phase in new[] { "activated-unpublished", "future-hint" })
                {
                    var key = KeyInRange(id.Parent, phase);
                    await CreateRace.VerifyAsync((source, target), (phase, epoch, phase == "future-hint" ? epoch + 1 : epoch),
                        (null, null), key, null, token);
                }

                foreach (var endpoint in new[] { source, target })
                {
                    foreach (var key in new[] { Primary, KeyInRange(id.Parent, "absent") })
                    {
                        var hint = CursorWire.DirectHint(endpoint, Cache, key, epoch);
                        await DynamicMinorityNativeProbe.VerifyAsync(endpoint.Address, hint, Cache, [key], token);
                    }
                }

                var expected = string.Create(CultureInfo.InvariantCulture, $"{position.Index},{position.Term}");
                if (restart == RestartPoint.Published)
                {
                    await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Confirmed, token);
                    before = catalog.Current!;
                    _ = await Assert.That(Decision(before).Applied).IsEqualTo(position);
                    _ = await Assert.That(Decision(before).Released).IsEqualTo(0UL);
                    await WaitForCatalogAsync(target, before.Revision, token);
                    expected = "published-before-restart";
                    await PutAsync(target, Primary, expected, token);
                }

                await TracePhysicalValuesAsync(hosts, $"before-restart attempt={id.Attempt:N} target={id.Target:N}", token);
                control.EnableWorker(static _ => { }, 1);
                await control.RestartWithoutGenesisAsync(token);
                await VerifyRecoveryAsync(hosts, new Observation(before, metadata.Term, expected), token);
                await TracePhysicalValuesAsync(hosts, $"after-restart attempt={id.Attempt:N}", token);
            }

            private static async Task TracePhysicalValuesAsync((ServerApplication App, Uri Address)[] hosts, string phase, CancellationToken token)
            {
                foreach (var (app, _) in hosts)
                {
                    var node = app.Services.Require<CatalogHostState>().LocalNodeId;
                    var entry = app.Services.Require<ICacheRawReader<StoredValue>>().GetEntryRaw(new CacheKey(Cache, Primary), token);
                    var value = entry?.ReplicaOrigin is { } origin ? $"{origin.Group:N}/{origin.Index}" : "missing";
                    await Console.Out.WriteLineAsync($"HandoffRestartProbe {phase} node={node} entry={value}".AsMemory(), token);
                }
            }
        }
    }
}
