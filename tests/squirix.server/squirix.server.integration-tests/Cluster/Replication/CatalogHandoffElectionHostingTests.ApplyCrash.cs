using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Restarts from a committed activation interrupted between its two physical writes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashDuringTargetApply(CancellationToken token) => FullRestart.ProcessCrash.RunAsync(token, true);

    private static partial class FullRestart
    {
        internal static partial class ProcessCrash
        {
            private const string SecondKey = "second" + Tag;

            private static async Task InterruptAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
            {
                var paused = await PauseAsync(hosts, true, token, SecondKey);
                var claim = paused.Claim;
                var target = await FindLeaderAsync(hosts, claim.Target.ToString("N"), null, token);
                var group = target.Committer.GroupId;
                var gate = ThrowHelper.Required(target.App.Services.Require<ILocalCacheMutationOperations<StoredValue>>() as ApplyGate, "Missing activation gate.");
                gate.Target = claim.Target;
                var activation = Task.Run(() => ActivateOnlyAsync(hosts, paused, token), token);
                try
                {
                    var first = await Task.WhenAny(gate.Pending.Task, activation).WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);
                    await first;
                    _ = await Assert.That(activation.IsCompleted).IsFalse();
                    var pending = await gate.Pending.Task;
                    var applied = string.Equals(pending, Key, StringComparison.Ordinal) ? SecondKey : Key;
                    var origin = await VerifyPrefixAsync(target.App, claim, applied, pending, token);
                    _ = await Assert.That(target.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
                    var status = await log!.GetStatusAsync(token);
                    var stage = (await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token))!;
                    _ = await Assert.That(stage.ActivationDecisionIndex).IsEqualTo(claim.Batch!.DecisionIndex);
                    _ = await Assert.That(stage.LastPosition.Index).IsEqualTo(origin.Index);
                    _ = await Assert.That(status.LastAppliedIndex).IsLessThan(origin.Index);
                    _ = await Assert.That(target.Committer.Applier.AppliedIndex).IsLessThan(origin.Index);
                    var read = DynamicMinorityNativeProbe.VerifyAsync(target.Address, (group, claim.Epoch, target.Term), "default", [pending], token);
                    var snapshot = await log.CaptureSnapshotAsync(token);
                    if (snapshot.Outcome == GroupSnapshotCaptureOutcome.Captured)
                        _ = await Assert.That(snapshot.Snapshot.LastIncludedIndex).IsLessThan(origin.Index);
                    _ = await Assert.That(await log.CompactThroughAsync(origin.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
                    await read;
                    _ = await Assert.That(activation.IsCompleted).IsFalse();
                    _ = await Assert.That(target.Committer.Applier.AppliedIndex).IsLessThan(origin.Index);
                    var view = target.App.Services.Require<CatalogHostState>().Current!;
                    _ = await Assert.That(view.Transfers[0]).IsEqualTo(claim);
                    var packed = Convert.ToBase64String(CatalogCheckpointStore.Pack(view));
                    var marker = $"{Marker}{paused.Term}|{origin.Index},{stage.LastPosition.Term}|{packed}";
                    await using var output = new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true };
                    await output.WriteLineAsync(marker.AsMemory(), token);
                    await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
                }
                finally
                {
                    gate.Resume.Set();
                    _ = await activation;
                }
            }

            private static async Task<ReplicaEntryOrigin> VerifyPrefixAsync(
                ServerApplication app, CatalogTransferClaim claim, string applied, string pending, CancellationToken token)
            {
                var cache = app.Services.Require<ILocalCacheRawReader<StoredValue>>();
                var origin = cache.GetEntryRaw(new CacheKey("default", applied), token)!.ReplicaOrigin;
                _ = await Assert.That(origin.Group).IsEqualTo(claim.Target);
                _ = await Assert.That(cache.GetEntryRaw(new CacheKey("default", pending), token)!.ReplicaOrigin.Group).IsEqualTo(claim.Source);
                return origin;
            }

            private sealed record ApplyGate(ILocalCacheMutationOperations<StoredValue> Inner) : ILocalCacheMutationOperations<StoredValue>
            {
                private int _writes;

                internal Guid Target { get; set; }

                internal TaskCompletionSource<string> Pending { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

                internal ManualResetEventSlim Resume { get; } = new();

                public void Set(CacheKey key, NodeCacheEntry<StoredValue> entry, CancellationToken cancellationToken, int? encodedLength = null)
                {
                    if (Target != Guid.Empty && entry.ReplicaOrigin.Group == Target && Interlocked.Increment(ref _writes) == 2)
                    {
                        Pending.SetResult(key.Key);
                        if (!Resume.Wait(TimeSpan.FromSeconds(35), cancellationToken))
                            throw new TimeoutException();
                    }

                    Inner.Set(key, entry, cancellationToken, encodedLength);
                }

                public bool Remove(CacheKey key, CancellationToken cancellationToken) => Inner.Remove(key, cancellationToken);

                public bool RemoveExpiration(CacheKey key, CancellationToken cancellationToken) => Inner.RemoveExpiration(key, cancellationToken);

                public bool Touch(CacheKey key, TimeSpan expiration, CancellationToken cancellationToken) => Inner.Touch(key, expiration, cancellationToken);

                public bool TryAdd(CacheKey key, NodeCacheEntry<StoredValue> entry, CancellationToken cancellationToken, int? encodedLength = null) =>
                    Inner.TryAdd(key, entry, cancellationToken, encodedLength);

                public bool TryReplace(CacheKey key, NodeCacheEntry<StoredValue> entry, CancellationToken cancellationToken) =>
                    Inner.TryReplace(key, entry, cancellationToken);

                public bool Update(CacheKey key, StoredValue value, CancellationToken cancellationToken) => Inner.Update(key, value, cancellationToken);

                internal static void Attach(TestServiceCollection services)
                {
                    ManualWorker.Suppress<CatalogHandoffWorker>(services);
                    var index = services.FindIndex(static entry => entry.ServiceType == typeof(ILocalCacheMutationOperations<StoredValue>));
                    var registration = services[index];
                    var factory = registration.ImplementationFactory!;
                    services[index] = registration with
                    {
                        ImplementationFactory = provider => new ApplyGate(ThrowHelper.Required(factory(provider) as ILocalCacheMutationOperations<StoredValue>, "Missing mutation service.")),
                    };
                }
            }
        }
    }
}
