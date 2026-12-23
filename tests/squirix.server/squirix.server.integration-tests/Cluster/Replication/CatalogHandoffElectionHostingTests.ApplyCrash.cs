using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Restarts from a committed activation interrupted between its two physical writes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashDuringTargetApply(CancellationToken token) => FullRestart.RangeRestart.RunAsync(nameof(CrashDuringTargetApply), token);

    private static partial class FullRestart
    {
        internal static partial class RangeRestart
        {
            private static async Task InterruptAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
            {
                var (metadata, target, id) = await DecideAsync(hosts, true, token);
                var catalog = target.App.Services.Require<CatalogHostState>();
                var claim = Decision(catalog.Current!);
                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (target.Committer.Applier.RangeParticipant is not RangeParticipant participant)
                    throw new InvalidOperationException("The replica must have an active range participant.");
                participant.ItemApplied = async stopping =>
                {
                    stopping.ThrowIfCancellationRequested();
                    _ = entered.TrySetResult();
                    await release.Task.WaitAsync(token);
                };

                var activation = ActivateAsync(metadata, id, token);
                try
                {
                    var first = await Task.WhenAny(entered.Task, activation).WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);
                    await first;
                    _ = await Assert.That(activation.IsCompleted).IsFalse();
                    var position = await VerifyStoppedPrefixAsync(target, id, token);
                    _ = await Assert.That(activation.IsCompleted).IsFalse();
                    var view = catalog.Current!;
                    _ = await Assert.That(Decision(view)).IsEqualTo(claim);
                    await SignalAsync(metadata.Term, position, view, token);
                    await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
                }
                finally
                {
                    participant.ItemApplied = null;
                    _ = release.TrySetResult();
                    await activation;
                }
            }

            private static async Task ActivateAsync(Authority metadata, RangeTransferIdentity id, CancellationToken token)
            {
                // The interrupted apply must not block the test that releases it.
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                token.ThrowIfCancellationRequested();
                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Confirmed, token);
            }

            private static async Task<string> VerifyStoppedPrefixAsync(Authority target, RangeTransferIdentity id, CancellationToken token)
            {
                var group = target.Committer.GroupId;
                var catalog = target.App.Services.Require<CatalogHostState>();
                var claim = Decision(catalog.Current!);
                var (origin, pending) = await VerifyPrefixAsync(target.App, id, token);
                _ = await Assert.That(target.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
                var status = await log!.GetStatusAsync(token);
                _ = await Assert.That(status.CommitIndex).IsGreaterThanOrEqualTo(origin.Index);
                var entries = await log.GetCommittedEntriesAsync(origin.Index - 1, 1, token);
                _ = await Assert.That(entries.Count).IsEqualTo(1);
                var record = RangeTransferRecord.Decode(entries[0].Payload.Span);
                _ = await Assert.That(record.Step).IsEqualTo(RangeTransferStep.Activate);
                _ = await Assert.That(record.Identity).IsEqualTo(id);
                _ = await Assert.That(record.Decision).IsEqualTo(new HandoffLogPosition(claim.Decision, claim.DecisionTerm));
                _ = await Assert.That(record.Position).IsEqualTo(new HandoffLogPosition(origin.Index, entries[0].Term));
                _ = await Assert.That(status.LastAppliedIndex).IsLessThan(origin.Index);
                _ = await Assert.That(target.Committer.Applier.AppliedIndex).IsLessThan(origin.Index);
                var hint = new ClusterDirectHint(group, id.Parent.Epoch, target.Term, true)
                {
                    Range = new NativeRangeStamp(id.Cluster, id.Parent.Id, id.TargetConfiguration, id.Attempt, RangePartitioner.Hash(pending)),
                };
                var read = DynamicMinorityNativeProbe.VerifyAsync(target.Address, hint, Cache, [pending], token);
                var snapshot = await log.CaptureSnapshotAsync(token);
                if (snapshot.Outcome == GroupSnapshotCaptureOutcome.Captured)
                    _ = await Assert.That(snapshot.Snapshot.LastIncludedIndex).IsLessThan(origin.Index);
                _ = await Assert.That(await log.CompactThroughAsync(origin.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
                await read;
                _ = await Assert.That(target.Committer.Applier.AppliedIndex).IsLessThan(origin.Index);
                var view = catalog.Current!;
                _ = await Assert.That(Decision(view)).IsEqualTo(claim);
                return $"{origin.Index},{record.Position.Term}";
            }

            private static async Task<(ReplicaEntryOrigin Origin, string Pending)> VerifyPrefixAsync(
                ServerApplication app, RangeTransferIdentity id, CancellationToken token)
            {
                var cache = app.Services.Require<ICacheRawReader<StoredValue>>();
                var second = KeyInRange(id.Parent, "second");
                var left = cache.GetEntryRaw(new CacheKey(Cache, Primary), token)!.ReplicaOrigin;
                var right = cache.GetEntryRaw(new CacheKey(Cache, second), token)!.ReplicaOrigin;
                var firstMoved = left.Group == id.Target;
                var moved = firstMoved ? left : right;
                var pending = firstMoved ? right : left;
                _ = await Assert.That(moved.Group).IsEqualTo(id.Target);
                _ = await Assert.That(pending.Group).IsEqualTo(id.Parent.Owner);
                return (moved, firstMoved ? second : Primary);
            }
        }
    }
}
