using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed partial class ParallelSlots
    {
        private static class CompareRetry
        {
            private const string Applied = "source-cas";

            internal static async Task<LostReply> LoseReplyAsync(Uri source, string key, VersionHistory history, CancellationToken token)
            {
                using var direct = CreateBinaryChannel(source);
                var observer = new CacheWireClient(direct);
                var seed = CreateWrite(key);

                // A versioned replacement preserves the original entry deadline.
                var deadline = DateTime.UtcNow.AddMinutes(10).AddTicks(1);
                seed.Entry = seed.Entry!.Value with { ExpiresUtc = deadline };
                var start = history.Begin();
                _ = await observer.SetEntryAsync(seed, cancellationToken: token);
                history.End(start, "SET", seed.OperationId, "ack", seed.Entry?.Value?.StringValue);
                var read = new GetEntryAsyncRequest { CacheName = seed.CacheName, Key = key };
                await using var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, source.Port), token);
                using var channel = CreateBinaryChannel(new UriBuilder(source) { Port = proxy.ListenEndPoint.Port }.Uri);
                var client = new CacheWireClient(channel);
                var expectedVersion = await history.ReadAsync(client, key, "catalog-ready", token);
                var request = new UpdateAsyncRequest
                {
                    CacheName = seed.CacheName,
                    Key = key,
                    OperationId = RpcOperationIdentity.New(),
                    ExpectedVersion = expectedVersion,
                    Entry = new CacheEntryWire { Value = new CacheValue { StringValue = Applied } },
                };

                proxy.Hold(ProxyDirection.UpstreamToClient);
                start = history.Begin();
                var pending = client.UpdateAsync(request, cancellationToken: token);
                await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
                _ = await Assert.That(pending.IsCompleted).IsFalse();
                var committed = await history.ReadAsync(observer, read.Key, Applied, token);
                await proxy.PartitionAsync();
                var lost = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That(lost.StatusCode).IsEqualTo(FrameStatus.Unavailable);
                history.End(start, "CAS", request.OperationId, "unknown", Applied, expectedVersion);
                return new LostReply(request, history, committed, deadline);
            }

            internal static async Task RunAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
                Authority metadata,
                (ParallelBatch Held, ParallelBatch Moving) batches,
                Keys[] keys,
                SlotRangeTrace model,
                (ParallelSlots Scenario, LostReply Lost) retry,
                CancellationToken token)
            {
                var moving = batches.Moving;
                var owner = moving.Intent.Parent;
                var groups = (Source: owner.Owner.ToString("N"), Target: moving.Intent.Target.ToString("N"));
                await retry.Scenario.FinishAsync(metadata, moving, model, keys, token);
                var pair = await CreateRace.FindAsync(cluster.Hosts, groups, null, token);
                var key = moving.Key;
                await VerifyActiveAsync(pair, key, owner.Epoch, "before", token);
                var request = retry.Lost.Request;
                var stale = CursorWire.DirectHint(pair.Source, request.CacheName, request.Key, owner.Epoch);
                using (var channel = CreateBinaryChannel(pair.Source.Address))
                    await CursorWire.VerifyNativeRefusalAsync(channel, stale, BinaryOperation.Update, request, UpdateAsyncResponse.Parser, null, token);

                var successor = await retry.Scenario.ReplaceAsync(cluster.Hosts, cluster.Control, pair.Target, token);
                await VerifyRetryAsync(successor, retry.Lost, token);
                metadata = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token);
                await retry.Scenario.EvidenceAsync(metadata, "compare-replayed", keys, model, token);
                await retry.Scenario.FinishAsync(metadata, batches.Held, model, keys, token);
                await RecoverAsync(cluster, groups.Target, retry.Lost, (batches.Held.Key, owner.Epoch + 1), token);
            }

            private static async Task RecoverAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
                string target,
                LostReply lost,
                (Keys Key, ulong Epoch) neighbor,
                CancellationToken token)
            {
                var current = await FindLeaderAsync(cluster.Hosts, target, null, token);
                var logs = current.App.Services.Require<ReplicaGroupRegistry>();
                _ = await Assert.That(logs.TryGetLog(target, out var log)).IsTrue();
                ulong checkpoint;
                using (await current.Committer.Gate.LockAsync(token))
                {
                    await current.Committer.Applier.FlushAsync(log!, current.App.Services.Require<IJournalCoordinator>(), token);
                    var snapshot = await log!.CaptureSnapshotAsync(token);
                    _ = await Assert.That(snapshot.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
                    var image = RangeGroupImage.Unpack(snapshot.Snapshot.RangeImage.Span);
                    var matches = 0;
                    foreach (var item in image.Receipts)
                    {
                        if (string.Equals(item.OperationId, lost.Request.OperationId, StringComparison.Ordinal))
                            matches++;
                    }

                    _ = await Assert.That(matches).IsEqualTo(1);
                    checkpoint = snapshot.Snapshot.LastIncludedIndex;
                    var compacted = await log.CompactThroughAsync(checkpoint, token);
                    _ = await Assert.That(compacted).IsEqualTo(GroupCompactionOutcome.Compacted);
                }

                await cluster.Control.RestartWithoutGenesisAsync(token);
                var next = await FindLeaderAsync(cluster.Hosts, target, null, token);
                _ = await Assert.That(next.Term).IsGreaterThan(current.Term);
                await VerifyRetryAsync(next, lost, token);
                await CursorWire.ReadAsync(next, neighbor.Epoch, Values(neighbor.Key, "before"), null, token);
                await lost.History.RaceAsync(next.Address, lost.Request.Key, lost.Version, token);
                await lost.History.SaveAsync(cluster.Hosts.Length, lost.Request.Key, (checkpoint, current.Term, next.Term), token);
            }

            private static async Task VerifyRetryAsync(Authority successor, LostReply lost, CancellationToken token)
            {
                var request = lost.Request;
                var history = lost.History;
                using var channel = CreateBinaryChannel(successor.Address);
                var client = new CacheWireClient(channel);
                var beforeVersion = await history.ReadAsync(client, request.Key, Applied, token);
                var deadline = lost.Deadline;
                var owner = successor.App.Services.Require<OwnerCache>().Value;
                var key = new CacheKey(request.CacheName, request.Key);
                _ = await Assert.That((await owner.GetEntryAsync(key, token))?.ExpiresUtc).IsEqualTo(deadline);
                _ = await Assert.That(beforeVersion.Span.SequenceEqual(lost.Version.Span)).IsTrue();
                _ = await Assert.That(await history.UpdateAsync(client, request, token)).IsTrue();

                var original = request.Entry;
                var start = history.Begin();
                request.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "changed" } };
                var mismatch = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                    client.UpdateAsync(request, cancellationToken: token),
                    TimeSpan.FromSeconds(8),
                    TimeProvider.System,
                    token);
                _ = await Assert.That((mismatch.StatusCode, mismatch.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ServerOpIdMismatchException.StableDetail));
                history.End(start, "CAS", request.OperationId, "refused", "changed", request.ExpectedVersion);

                request.Entry = original;
                var id = request.OperationId;
                request.OperationId = RpcOperationIdentity.New();
                _ = await Assert.That(await history.UpdateAsync(client, request, token)).IsFalse();
                request.OperationId = id;
                var afterVersion = await history.ReadAsync(client, request.Key, Applied, token);
                _ = await Assert.That((await owner.GetEntryAsync(key, token))?.ExpiresUtc).IsEqualTo(deadline);
                _ = await Assert.That(afterVersion.Span.SequenceEqual(beforeVersion.Span)).IsTrue();
            }

            internal sealed record LostReply(UpdateAsyncRequest Request, VersionHistory History, ReadOnlyMemory<byte> Version, DateTime Deadline);
        }
    }
}
