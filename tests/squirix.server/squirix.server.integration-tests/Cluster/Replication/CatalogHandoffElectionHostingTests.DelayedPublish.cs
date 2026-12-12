using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>A staged activation must not replace newer neighboring data or receipts on the same target.</summary>
    /// <param name="replicas">Number of voters in each data group.</param>
    /// <param name="reverse">Delay the second slot instead of the first.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(3, false)]
    [Arguments(3, true)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    [Timeout(150_000)]
    public Task DelayedPublishKeepsNeighborWrites(int replicas, bool reverse, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, reverse, true, ParallelSchedule.DelayedPublish, token);

    private sealed partial class ParallelSlots
    {
        private static class DelayedPublish
        {
            internal static async Task RunAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
                Authority metadata,
                (CursorHandoff.PendingBatch Late, CursorHandoff.PendingBatch Early) batches,
                Keys[] keys,
                SlotRangeTrace model,
                ParallelSlots scenario,
                CancellationToken token)
            {
                var (late, early) = batches;
                var held = keys[0].Slot == late.Intent.Slot ? keys[0] : keys[1];
                var sibling = keys[0].Slot == early.Intent.Slot ? keys[0] : keys[1];
                var groups = (Source: late.Intent.Source.ToString("N"), Target: late.Intent.Target.ToString("N"));
                var pair = await CreateRace.FindAsync(cluster.Hosts, groups, null, token);
                var prepared = pair.Target.Committer.Applier.AppliedIndex;
                await scenario.DecideAsync(metadata, late, model, keys, token);
                var pending = metadata.App.Services.Require<CatalogHostState>().Current!;
                var decision = CatalogTransferLedger.Find(pending.Transfers, held.Slot)!.Batch!.Decision!;
                _ = await Assert.That(decision.Ready.Index).IsGreaterThan(prepared);
                await scenario.FinishAsync(metadata, early, model, keys, token);
                await VerifyActiveAsync(pair, sibling, early.Intent.Epoch, "before", token);
                await CursorWire.VerifyFencedAsync(pair, late.Intent.Epoch, ProbeKeys(held), held.History, token);

                var stationary = pending.Slots!.Find(keys[2].Slot);
                _ = await Assert.That(stationary.GroupId).IsEqualTo(late.Intent.Target);
                var writes = await Task.WhenAll(
                    WriteAsync(pair.Target, sibling, early.Intent.Epoch + 1, "sibling-ack", token),
                    WriteAsync(pair.Target, keys[2], stationary.Epoch, "independent-ack", token));
                await VerifyWritesAsync(pair.Target, writes, token);
                var before = await VerifyPendingAsync(pair.Target, held.Slot, decision.Ready, writes, token);
                await scenario.EvidenceAsync(metadata, "neighbor-writes-before-publication", keys, model, token);

                await scenario.PublishAsync(metadata, late, model, keys, token);
                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                var published = pair.Target.Committer.Applier.AppliedIndex;
                _ = await Assert.That(published).IsGreaterThan(before);
                var successor = await scenario.ReplaceAsync(cluster.Hosts, cluster.Control, pair.Target, token);
                var trace = $"delayed slot={held.Slot} sibling={sibling.Slot} target={groups.Target} prior={prepared} ready={decision.Ready} writes={before} published={published}";
                await Console.Out.WriteLineAsync(trace.AsMemory(), token);
                await VerifyRecoveredAsync(cluster.Hosts, successor, (held, late.Intent.Epoch + 1, revision), writes, (scenario, keys, model), "after-election", token);
                await cluster.Control.RestartWithoutGenesisAsync(token);
                var restored = await FindLeaderAsync(cluster.Hosts, groups.Target, null, token, TimeSpan.FromSeconds(40));
                await VerifyRecoveredAsync(cluster.Hosts, restored, (held, late.Intent.Epoch + 1, revision), writes, (scenario, keys, model), "after-restart", token);
            }

            private static async Task<ulong> VerifyPendingAsync(Authority leader, int slot, HandoffLogPosition ready, Receipt[] writes, CancellationToken token)
            {
                var committer = leader.Committer;
                var applied = committer.Applier.AppliedIndex;
                _ = await Assert.That(committer.Registry.TryGetLog(committer.GroupId, out var log)).IsTrue();
                var stage = await log!.ReadTargetStageAsync(slot, applied, token);
                _ = await Assert.That(stage?.Ready).IsEqualTo(ready);
                _ = await Assert.That(stage!.IsTerminal).IsFalse();
                foreach (var write in writes)
                {
                    var index = write.Outcome.LogIndex;
                    _ = await Assert.That(index).IsGreaterThan(ready.Index);
                    _ = await Assert.That(index).IsLessThanOrEqualTo(applied);
                    await Console.Out.WriteLineAsync($"neighbor slot={write.Key.Slot} operation={write.Operation} index={index} term={write.Outcome.Term}".AsMemory(), token);
                }

                return applied;
            }

            private static async Task<Receipt> WriteAsync(Authority leader, Keys key, ulong epoch, string phase, CancellationToken token)
            {
                var value = phase + "-" + key.Native;
                var bytes = Encoding.UTF8.GetBytes(value);
                var request = CreateWrite(key.Native);
                request.CacheName = CursorWire.Cache;
                request.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = bytes } };
                using var channel = CreateBinaryChannel(leader.Address);
                var call = key.History!.Begin(leader, epoch, "Native", "SET", key.Native);
                _ = await new CacheWireClient(channel).SetEntryAsync(request, cancellationToken: token);
                call.Complete("ack", value);
                var fingerprint = ReplicaOperationFingerprints.Set(request.OperationId, request.CacheName, key.Native, new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(bytes)));
                var outcome = await LookupAsync(leader, request.OperationId, fingerprint);
                return new Receipt(key, epoch, value, request.OperationId, fingerprint, outcome);
            }

            private static async Task<GroupIdempotencyRecord> LookupAsync(Authority leader, string operation, byte[] fingerprint)
            {
                var committer = leader.Committer;
                _ = await Assert.That(committer.Registry.TryGetLog(committer.GroupId, out var log)).IsTrue();
                var result = log!.Idempotency.Lookup(CursorWire.Cache, operation, fingerprint, out var outcome);
                _ = await Assert.That(result).IsEqualTo(GroupIdempotencyLookup.Found);
                _ = await Assert.That(outcome.IsResolved).IsTrue();
                return outcome;
            }

            private static async Task VerifyWritesAsync(Authority leader, Receipt[] writes, CancellationToken token)
            {
                foreach (var write in writes)
                {
                    var key = write.Key.Native;
                    await CursorWire.ReadAsync(leader, write.Epoch, (key, write.Value, key, write.Value), write.Key.History, token);
                    var (_, _, resp, value) = Values(write.Key, "before");
                    await CursorWire.ReadAsync(leader, write.Epoch, (resp, value, resp, value), write.Key.History, token);
                    var actual = await LookupAsync(leader, write.Operation, write.Fingerprint);
                    _ = await Assert.That((actual.LogIndex, actual.Term)).IsEqualTo((write.Outcome.LogIndex, write.Outcome.Term));
                    _ = await Assert.That(actual.OutcomePayload.Span.SequenceEqual(write.Outcome.OutcomePayload.Span)).IsTrue();
                }
            }

            private static async Task VerifyRecoveredAsync(
                (ServerApplication App, Uri Address)[] hosts,
                Authority leader,
                (Keys Held, ulong Epoch, ulong Revision) late,
                Receipt[] writes,
                (ParallelSlots Scenario, Keys[] Keys, SlotRangeTrace Model) trace,
                string phase,
                CancellationToken token)
            {
                await WaitForCatalogAsync(leader, late.Revision, token);
                await CursorWire.ReadAsync(leader, late.Epoch, Values(late.Held, "before"), late.Held.History, token);
                await VerifyWritesAsync(leader, writes, token);
                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, late.Revision, token);
                await trace.Scenario.EvidenceAsync(metadata, phase, trace.Keys, trace.Model, token);
            }

            private sealed record Receipt(Keys Key, ulong Epoch, string Value, string Operation, byte[] Fingerprint, GroupIdempotencyRecord Outcome);
        }
    }
}
