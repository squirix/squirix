using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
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
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Stops one target leader at each boundary of two entries and three operation receipts.</summary>
    /// <param name="prefix">Number of completed image items.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task TargetVoterStopsDuringApply(int prefix, CancellationToken token) =>
        FullRestart.RunInterruptedApplyAsync(3, prefix, token);

    /// <summary>Stops one target leader at each boundary of two entries and three operation receipts.</summary>
    /// <param name="prefix">Number of completed image items.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(60_000)]
    public Task FiveVoterTargetStopsDuringApply(int prefix, CancellationToken token) =>
        FullRestart.RunInterruptedApplyAsync(5, prefix, token);

    private static partial class FullRestart
    {
        private const string DeclinedValue = "must-never-appear";

        internal static async Task RunInterruptedApplyAsync(int replicas, int prefix, CancellationToken token)
        {
            var ballots = new ConcurrentQueue<string>();
            try
            {
                await RunHandoffAsync(default, token, replicas: replicas, apply: (prefix, ballots));
            }
            catch (Exception)
            {
                foreach (var ballot in ballots)
                    Console.WriteLine(ballot);

                throw;
            }
        }

        internal static async Task InterruptVoterAsync(
            (ServerApplication App, Uri Address)[] hosts, CursorHosts control, TaskCompletionSource start, int prefix, CancellationToken token)
        {
            var declined = new TryAddEntryAsyncRequest
            {
                OperationId = RpcOperationIdentity.New(),
                CacheName = "default",
                Key = Key,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = DeclinedValue } },
            };
            var paused = await PauseAsync(hosts, true, token, "second" + Tag, declined);
            var claim = paused.Claim;
            var target = await FindLeaderAsync(hosts, claim.Target.ToString("N"), null, token);
            var group = target.Committer.GroupId;
            var stationary = await SeedControlAsync(hosts, claim, token);
            var receipts = await ReadReceiptsAsync(target, claim, declined.OperationId, token);
            var gate = new ItemGate(prefix);
            target.Committer.Applier.TargetActivation!.ItemApplied = gate.ObserveAsync;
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
                static pair => pair.state.Current is { Slots: { } slots } view && slots.Find(pair.claim.Slot).GroupId == pair.claim.Target &&
                               CatalogTransferLedger.Find(view.Transfers, pair.claim.Slot) == null,
                TimeSpan.FromSeconds(15),
                TimeProvider.System,
                token);
            _ = await Assert.That(state.Current!.Slots!.Find(claim.Slot).Epoch).IsEqualTo(claim.Epoch + 1);
            await VerifyReceiptsAsync(successor, receipts, position, token);
            await VerifyValueAsync(successor.Address, Key, "catalog-ready", token);
            await VerifyValueAsync(successor.Address, "second" + Tag, "second-confirmed", token);
            await control.RestartAsync(target.Address, token);
            var (restarted, _) = Array.Find(hosts, host => host.Address == target.Address);
            var catalog = restarted.Services.Require<CatalogHostState>();
            await (catalog, state.Current.Revision).WaitUntilAsync(static pair => pair.catalog.Current?.Revision >= pair.Revision, token);
            await VerifyRestartedAsync(restarted, claim, position, token);
            var current = await FindLeaderAsync(hosts, group, null, token);
            await VerifyReceiptsAsync(current, receipts, position, token);
            await VerifyDeclineAsync(current, declined, token);
            await VerifyControlAsync(hosts, stationary, claim, token);
        }

        private static async Task<(CatalogSlotMap Map, string Key)> SeedControlAsync(
            (ServerApplication App, Uri Address)[] hosts, CatalogTransferClaim claim, CancellationToken token)
        {
            var view = hosts[0].App.Services.Require<CatalogHostState>().Current!;
            var range = FindUnrelatedRange(view, claim.Source, claim.Target);
            var key = KeyInRange(in range, "apply-control");
            var leader = await FindLeaderAsync(hosts, range.GroupId.ToString("N"), null, token);
            using var channel = CreateBinaryChannel(leader.Address);
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);
            return (view.Slots!, key);
        }

        private static async Task VerifyControlAsync(
            (ServerApplication App, Uri Address)[] hosts, (CatalogSlotMap Map, string Key) control, CatalogTransferClaim claim, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var map = metadata.App.Services.Require<CatalogHostState>().Current!.Slots!;
            for (var slot = 0; slot < RedisHashSlot.Count; slot++)
            {
                var old = control.Map.Find(slot);
                var current = map.Find(slot);
                var expected = slot == claim.Slot ? (claim.Target, claim.Epoch + 1) : (old.GroupId, old.Epoch);
                if ((current.GroupId, current.Epoch) != expected)
                    throw new InvalidDataException($"Unexpected owner or epoch for slot {slot}.");
            }

            var group = control.Map.Find(RedisHashSlot.GetSlot(control.Key)).GroupId;
            var leader = await FindLeaderAsync(hosts, group.ToString("N"), null, token);
            await VerifyValueAsync(leader.Address, control.Key, "catalog-ready", token);
        }

        private static async Task<List<GroupIdempotencyRecord>> ReadReceiptsAsync(Authority target, CatalogTransferClaim claim, string declined, CancellationToken token)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var stage = await log!.ReadTargetStageAsync(claim.Slot, claim.Batch!.Decision!.Ready.Index, token);
            var reader = new ReplicaHandoffImageReader(log, stage!);
            var receipts = new List<GroupIdempotencyRecord>();
            var count = 0;
            while (await reader.ReadAsync(token) is { } item)
            {
                count++;
                if (item.Outcome is { } outcome)
                    receipts.Add(outcome);
            }

            _ = await Assert.That((count, receipts.Count)).IsEqualTo((5, 3));
            _ = await Assert.That(receipts.Exists(record => string.Equals(record.OperationId, declined, StringComparison.Ordinal))).IsTrue();
            return receipts;
        }

        private static async Task<HandoffLogPosition> StopApplyingAsync(Authority target, CatalogTransferClaim claim, ItemGate gate, CancellationToken token)
        {
            try
            {
                await gate.Reached.Task.WaitAsync(TimeSpan.FromSeconds(12), TimeProvider.System, token);
                var group = target.Committer.GroupId;
                _ = await Assert.That(target.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
                var status = await log!.GetStatusAsync(token);
                var stage = (await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token))!;
                _ = await Assert.That(stage.ActivationDecisionIndex).IsEqualTo(claim.Batch!.DecisionIndex);
                var position = stage.LastPosition;
                _ = await Assert.That(status.LastAppliedIndex).IsLessThan(position.Index);
                _ = await Assert.That(target.Committer.Applier.AppliedIndex).IsLessThan(position.Index);
                var read = DynamicMinorityNativeProbe.VerifyAsync(target.Address, (group, claim.Epoch, target.Term), "default", [Key, "second" + Tag], token);
                var snapshot = await log.CaptureSnapshotAsync(token);
                if (snapshot.Outcome == GroupSnapshotCaptureOutcome.Captured)
                    _ = await Assert.That(snapshot.Snapshot.LastIncludedIndex).IsLessThan(position.Index);
                await read;
                _ = await Assert.That(await log.CompactThroughAsync(position.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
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
                return position;
            }
            finally
            {
                _ = gate.Stop.TrySetResult();
            }
        }

        private static async Task CaptureAsync(Authority target, CancellationToken token)
        {
            using var pin = target.Committer.TransferPin.Begin();
            _ = await target.Committer.CaptureForTransferAsync(
                (target.Committer.RunningPipeline!, target.Term),
                target.App.Services.Require<IJournalCoordinator>(),
                pin,
                token);
        }

        private static async Task VerifyRestartedAsync(ServerApplication app, CatalogTransferClaim claim, HandoffLogPosition position, CancellationToken token)
        {
            var group = claim.Target.ToString("N");
            var applier = app.Services.Require<ReplicaGroupAppliers>().For(group);
            await applier.WaitAppliedAsync(position.Index, token).WaitAsync(TimeSpan.FromSeconds(8), TimeProvider.System, token);
            var cache = app.Services.Require<ILocalCacheRawReader<StoredValue>>();
            foreach (var key in new[] { Key, "second" + Tag })
            {
                var entry = cache.GetEntryRaw(new CacheKey("default", key), token);
                _ = await Assert.That(entry?.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(claim.Target, position.Index));
            }
        }

        private static async Task VerifyReceiptsAsync(Authority target, List<GroupIdempotencyRecord> receipts, HandoffLogPosition position, CancellationToken token)
        {
            await target.Committer.ConfirmReadAsync(token);
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            foreach (var expected in receipts)
            {
                var lookup = log!.Idempotency.Lookup(expected.OperationScope, expected.OperationId, expected.OperationFingerprint.Span, out var found);
                _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
                _ = await Assert.That((found.LogIndex, found.Term)).IsEqualTo((position.Index, position.Term));
                _ = await Assert.That(found.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
            }
        }

        private static async Task VerifyDeclineAsync(Authority current, TryAddEntryAsyncRequest declined, CancellationToken token)
        {
            await VerifyValueAsync(current.Address, Key, "catalog-ready", token);
            await VerifyValueAsync(current.Address, "second" + Tag, "second-confirmed", token);
            using var channel = CreateBinaryChannel(current.Address);
            var client = new CacheWireClient(channel);
            var remove = new RemoveAsyncRequest { CacheName = "default", Key = Key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await client.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(declined, cancellationToken: token)).Added).IsFalse();
            var read = new GetValueAsyncRequest { CacheName = "default", Key = Key };
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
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
