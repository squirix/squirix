using System;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal static partial class FullRestart
    {
        private const string DeclinedValue = "must-never-appear";

        internal static async Task InterruptVoterAsync(
            (ServerApplication App, Uri Address)[] hosts,
            CursorHosts control,
            TaskCompletionSource start,
            int prefix,
            CancellationToken token)
        {
            var declined = new TryAddEntryAsyncRequest
            {
                OperationId = RpcOperationIdentity.New(),
                CacheName = "default",
                Key = Key,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = DeclinedValue } },
            };
            var claim = await DecideImageAsync(hosts, declined, token);
            var target = await FindLeaderAsync(hosts, claim.Target.ToString("N"), null, token);
            var group = target.Committer.GroupId;
            var stationary = await SeedControlAsync(hosts, claim, token);
            var receipts = await ReadReceiptsAsync(target, claim, declined.OperationId, token);
            var gate = new ItemGate(prefix);
            if (target.Committer.Applier.RangeParticipant is not RangeParticipant participant)
                throw new InvalidOperationException("The replica must have an active range participant.");

            // Receipts are imported as one immutable image. Exercise both sides of that change,
            // each of the two physical writes and the final cut before publishing the applied prefix.
            participant.BeforeImport = gate.ObserveAsync;
            participant.AfterImport = gate.ObserveAsync;
            participant.ItemApplied = gate.ObserveAsync;
            participant.BeforeApplied = gate.ObserveAsync;
            start.SetResult();
            var position = await StopApplyingAsync(target, claim, gate, token);
            var live = Array.FindAll(hosts, host => host.App != target.App);
            Authority successor;
            try
            {
                successor = await FindLeaderAsync(live, group, null, token, TimeSpan.FromSeconds(15));
            }
            catch (TimeoutException)
            {
                await ReportVotersAsync(live, group, token);
                throw;
            }

            _ = await Assert.That(successor.Term).IsGreaterThan(target.Term);
            var state = successor.App.Services.Require<CatalogHostState>();
            await (state, claim).WaitUntilAsync(
                static pair => RangeHandoffProof.Find(pair.state.Current, pair.claim) is { Released: > 0, Aborted: false },
                TimeSpan.FromSeconds(15),
                TimeProvider.System,
                token);
            var published = RangeHandoffProof.Find(state.Current, claim)!;
            _ = await Assert.That(published.Applied).IsEqualTo(position);
            _ = await Assert.That(published.Change.Successors[0].Epoch).IsEqualTo(claim.Parent.Epoch + 1);
            await VerifyReceiptsAsync(successor, claim, receipts, position, token);
            await VerifyValueAsync(successor.Address, Key, "catalog-ready", token);
            await VerifyValueAsync(successor.Address, Second(claim), "second-confirmed", token);
            await control.RestartAsync(target.Address, token);
            var (restarted, _) = Array.Find(hosts, host => host.Address == target.Address);
            await WaitForLocalGroupAsync(restarted, state.Current!.Revision, group, token);
            await VerifyRestartedAsync(restarted, claim, position, token);
            var current = await FindLeaderAsync(hosts, group, null, token);
            await VerifyReceiptsAsync(current, claim, receipts, position, token);
            await VerifyDeclineAsync(current, claim, declined, token);
            await VerifyControlAsync(hosts, stationary, claim, token);
        }

        internal static async Task RunInterruptedApplyAsync(int replicas, int prefix, CancellationToken token)
        {
            var ballots = new ConcurrentQueue<string>();
            try
            {
                await TransferRunner.RunHandoffAsync(default, token, replicas: replicas, interruption: (RestartPoint.None, (prefix, ballots)));
            }
            catch (Exception)
            {
                foreach (var ballot in ballots)
                    TestContext.GetRequiredCurrent().Output.WriteLine(ballot);

                throw;
            }
        }

        private static async Task CaptureAsync(Authority target, CancellationToken token)
        {
            using var pin = target.Committer.TransferPin.Begin();
            _ = await target.Committer.CaptureForTransferAsync((target.Committer.RunningPipeline!, target.Term), target.App.Services.Require<IJournalCoordinator>(), pin, token);
        }

        private static async Task<RangeTransferIdentity> DecideImageAsync((ServerApplication App, Uri Address)[] hosts, TryAddEntryAsyncRequest? declined, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(35), TimeProvider.System, token);
            var initial = catalog.Current!;
            if (!NativeRangeAuthority.TryResolve(initial, "default", Key, out var route))
                throw new InvalidDataException("Missing initial source.");

            var parent = route.Parent;
            var target = Other(initial.Groups!, parent.Owner);
            var source = await FindLeaderAsync(hosts, parent.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(source, initial.Revision, token);
            using var channel = CreateBinaryChannel(source.Address);
            var client = new CacheWireClient(channel);
            await VerifyWriteAsync(client, Key, token);
            if (declined != null)
            {
                var second = CreateWrite(KeyInRange(in parent, "second"));
                second.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "second-confirmed" } };
                _ = await client.SetEntryAsync(second, cancellationToken: token);

                // A preflight check can reject a duplicate without producing a committed receipt.
                source = await FindLeaderAsync(hosts, parent.Owner.ToString("N"), null, token);
                var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText(DeclinedValue), Version = 1 };
                try
                {
                    _ = await Assert.That(await source.Committer.CommitTryAddAsync(declined.OperationId, declined.CacheName, declined.Key, entry, token)).IsFalse();
                }
                catch (SquirixException error) when (error.Code == SquirixErrorCode.CommitOutcomeUnknown)
                {
                    var details = await CatalogElectionDiagnostics.DescribeAsync(hosts, source.Committer.GroupId, null, token);
                    TestContext.GetRequiredCurrent().Output.WriteLine($"Declined receipt before voter interruption: {declined.OperationId} leader={source.Address} term={source.Term} {details}");
                    throw;
                }
            }

            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, initial.Revision, token);
            var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Decided, token);
            var view = metadata.App.Services.Require<CatalogHostState>().Current!;
            var decision = await Assert.That(RangeHandoffProof.Find(view, id)).IsNotNull();
            _ = await Assert.That(decision.Published).IsEqualTo(0UL);
            await (hosts, view.Revision).WaitUntilAsync(static current => HasAppliedCatalog(current.hosts, current.Revision), token);
            return id;
        }

        private static async Task<GroupIdempotencyRecord[]> ReadReceiptsAsync(Authority target, RangeTransferIdentity claim, string declined, CancellationToken token)
        {
            var evidence = await ReadSealedAsync(target, claim, token);
            _ = await Assert.That((evidence.Keys, evidence.Receipts.Length)).IsEqualTo((2, 3));
            _ = await Assert.That(Array.Exists(evidence.Receipts, record => string.Equals(record.OperationId, declined, StringComparison.Ordinal))).IsTrue();
            return evidence.Receipts;
        }

        private static string Second(RangeTransferIdentity claim) => KeyInRange(claim.Parent, "second");

        private static async Task<(ImmutableArray<RangeRoute> Map, string Key)> SeedControlAsync(
            (ServerApplication App, Uri Address)[] hosts,
            RangeTransferIdentity claim,
            CancellationToken token)
        {
            var ranges = hosts[0].App.Services.Require<CatalogHostState>().Current!.Ranges!.Routes;
            foreach (var range in ranges)
            {
                if (range.Owner == claim.Parent.Owner || range.Owner == claim.Target)
                    continue;
                var key = KeyInRange(in range, "apply-control");
                var leader = await FindLeaderAsync(hosts, range.Owner.ToString("N"), null, token);
                using var channel = CreateBinaryChannel(leader.Address);
                await VerifyWriteAsync(new CacheWireClient(channel), key, token);
                return (ranges, key);
            }

            throw new InvalidDataException("The test requires an independent control group.");
        }

        private static async Task<HandoffLogPosition> StopApplyingAsync(Authority target, RangeTransferIdentity claim, ItemGate gate, CancellationToken token)
        {
            try
            {
                await gate.Reached.Task.WaitAsync(TimeSpan.FromSeconds(12), TimeProvider.System, token);
                var group = target.Committer.GroupId;
                _ = await Assert.That(target.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
                var status = await log!.GetStatusAsync(token);
                var view = target.App.Services.Require<CatalogHostState>().Current!;
                var proof = RangeHandoffProof.Find(view, claim)!;
                var entries = await log.GetCommittedEntriesAsync(proof.Ready!.Value.Index, int.CreateChecked(status.CommitIndex - proof.Ready.Value.Index), token);
                RangeTransferRecord? activation = null;
                foreach (var entry in entries)
                {
                    if (!ReplicaEntryPolicy.IsRangeTransfer(entry.Payload.Span))
                        continue;
                    var record = RangeTransferRecord.Decode(entry.Payload.Span);
                    if (record.Identity == claim && record.Step == RangeTransferStep.Activate)
                    {
                        _ = await Assert.That(activation).IsNull();
                        _ = await Assert.That(record.Position).IsEqualTo(new HandoffLogPosition(entry.LogIndex, entry.Term));
                        activation = record;
                    }
                }

                _ = await Assert.That(activation?.Decision).IsEqualTo(new HandoffLogPosition(proof.Decision, proof.DecisionTerm));
                var position = activation!.Position;
                _ = await Assert.That(status.LastAppliedIndex).IsLessThan(position.Index);
                _ = await Assert.That(target.Committer.Applier.AppliedIndex).IsLessThan(position.Index);
                var read = Task.WhenAll(RefuseTargetAsync(target, claim, Key, token), RefuseTargetAsync(target, claim, Second(claim), token));
                var snapshot = await log.CaptureSnapshotAsync(token);
                if (snapshot.Outcome == GroupSnapshotCaptureOutcome.Captured)
                    _ = await Assert.That(snapshot.Snapshot.LastIncludedIndex).IsLessThan(position.Index);
                await read;
                _ = await Assert.That(await log.CompactThroughAsync(position.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
                await VerifyCancelledReadsAsync(target, gate, token);
                return position;
            }
            finally
            {
                _ = gate.Stop.TrySetResult();
            }
        }

        private static async Task VerifyCancelledReadsAsync(Authority target, ItemGate gate, CancellationToken token)
        {
            using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token);
            var quorumRead = target.Committer.ConfirmReadAsync(lifetime.Token);
            var transfer = CaptureAsync(target, lifetime.Token);
            _ = await Assert.That(quorumRead.IsCompleted).IsFalse();
            _ = await Assert.That(transfer.IsCompleted).IsFalse();
            var stopping = target.App.DisposeAsync();
            await lifetime.CancelAsync();
            _ = gate.Stop.TrySetResult();
            await stopping;
            await Task.WhenAll(quorumRead, transfer).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            _ = await Assert.That(quorumRead.IsCanceled).IsTrue();
            _ = await Assert.That(transfer.IsCanceled).IsTrue();
        }

        private static async Task VerifyControlAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (ImmutableArray<RangeRoute> Map, string Key) control,
            RangeTransferIdentity claim,
            CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var state = metadata.App.Services.Require<CatalogHostState>().Current!;
            var map = state.Ranges!.Routes;
            var moved = RangeHandoffProof.Find(state, claim)!.Change.Successors[0];
            _ = await Assert.That((moved.Owner, moved.Epoch, moved.Start, moved.End)).IsEqualTo((claim.Target, claim.Parent.Epoch + 1, claim.Parent.Start, claim.Parent.End));
            _ = await Assert.That(map.Length).IsEqualTo(control.Map.Length);
            for (var index = 0; index < map.Length; index++)
                _ = await Assert.That(map[index]).IsEqualTo(control.Map[index] == claim.Parent ? moved : control.Map[index]);

            if (!NativeRangeAuthority.TryResolve(state, "default", control.Key, out var route))
                throw new InvalidDataException("Missing unaffected range.");
            var leader = await FindLeaderAsync(hosts, route.Placement.StorageId, null, token);
            await VerifyValueAsync(leader.Address, control.Key, "catalog-ready", token);
        }

        private static async Task VerifyDeclineAsync(Authority current, RangeTransferIdentity claim, TryAddEntryAsyncRequest declined, CancellationToken token)
        {
            await VerifyValueAsync(current.Address, Key, "catalog-ready", token);
            await VerifyValueAsync(current.Address, Second(claim), "second-confirmed", token);
            using var channel = CreateBinaryChannel(current.Address);
            var client = new CacheWireClient(channel);
            var remove = new RemoveAsyncRequest { CacheName = "default", Key = Key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await client.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(declined, cancellationToken: token)).Added).IsFalse();
            var read = new GetValueAsyncRequest { CacheName = "default", Key = Key };
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
        }

        private static async Task VerifyReceiptsAsync(
            Authority target,
            RangeTransferIdentity claim,
            GroupIdempotencyRecord[] receipts,
            HandoffLogPosition position,
            CancellationToken token)
        {
            await target.Committer.ConfirmReadAsync(token);
            var receiptPrefix = await target.Committer.Applier.WaitForStablePrefixAsync(token, position.Index, true);
            var image = receiptPrefix.Image;
            foreach (var expected in receipts)
            {
                var matches = 0;
                foreach (var import in image.Imports)
                {
                    var found = image.Receipts[import.Receipt];
                    if (!string.Equals(expected.OperationId, found.OperationId, StringComparison.Ordinal) || !string.Equals(
                            expected.OperationScope,
                            found.OperationScope,
                            StringComparison.Ordinal))
                        continue;

                    _ = await Assert.That((import.Activation, import.Attempt, import.Source)).IsEqualTo((position, claim.Attempt, claim.Parent.Owner));
                    _ = await Assert.That((found.LogIndex, found.Term, found.Kind)).IsEqualTo((expected.LogIndex, expected.Term, expected.Kind));
                    _ = await Assert.That(found.RoutingKey.Span.SequenceEqual(expected.RoutingKey.Span)).IsTrue();
                    _ = await Assert.That(found.OperationFingerprint.Span.SequenceEqual(expected.OperationFingerprint.Span)).IsTrue();
                    _ = await Assert.That(found.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
                    matches++;
                }

                _ = await Assert.That(matches).IsEqualTo(1);
            }
        }

        private static async Task VerifyRestartedAsync(
            ServerApplication app,
            RangeTransferIdentity claim,
            HandoffLogPosition position,
            CancellationToken token,
            string firstKey = Key)
        {
            var group = claim.Target.ToString("N");
            var applier = app.Services.Require<ReplicaGroupAppliers>().For(group);
            await applier.WaitAppliedAsync(position.Index, token).WaitAsync(TimeSpan.FromSeconds(8), TimeProvider.System, token);
            var cache = app.Services.Require<ICacheRawReader<StoredValue>>();
            foreach (var key in new[] { firstKey, Second(claim) })
            {
                var entry = cache.GetEntryRaw(new CacheKey("default", key), token);
                _ = await Assert.That(entry?.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(claim.Target, position.Index));
            }
        }

        private static Task WaitForLocalGroupAsync(ServerApplication restarted, ulong revision, string group, CancellationToken token)
        {
            // Catalog publication precedes local log registration. Both must be visible before looking up the applier.
            var catalog = restarted.Services.Require<CatalogHostState>();
            var registry = restarted.Services.Require<ReplicaGroupRegistry>();
            return (catalog, revision, registry, group).WaitUntilAsync(
                static item => item.catalog.Current?.Revision >= item.revision && item.registry.TryGetLog(item.group, out _),
                token);
        }

        private sealed class ItemGate
        {
            private int _remaining;

            internal ItemGate(int prefix)
            {
                _remaining = prefix;
            }

            internal TaskCompletionSource Reached { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            internal TaskCompletionSource Stop { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            internal async ValueTask ObserveAsync(CancellationToken token)
            {
                if (Interlocked.Decrement(ref _remaining) > 0)
                    return;

                _ = Reached.TrySetResult();
                await Stop.Task.WaitAsync(token);
                throw new IOException("Target voter stopped during image application.");
            }
        }
    }
}
