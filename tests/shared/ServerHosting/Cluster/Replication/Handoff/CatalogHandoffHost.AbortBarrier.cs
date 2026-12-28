using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static partial class CompetingDecision
    {
        internal static async Task RejectAsync(Authority metadata, Authority recipient, RangeTransferRecord proposal, CancellationToken token)
        {
            var sender = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            var handler = recipient.App.Services.Require<IRangeHandoffHandler>();
            var frame = new RangePeerFrame
            {
                Action = RangePeerAction.Append,
                Term = recipient.Term,
                Group = proposal.Group,
                Identity = proposal.Identity,
                Record = proposal,
            };
            _ = await Assert.That(frame.IsRequest()).IsTrue();
            var applier = recipient.Committer.Applier;
            var initialPrefix = await applier.WaitForStablePrefixAsync(token);
            var before = initialPrefix.ForkReplay().Latest(proposal.Identity.Attempt);
            try
            {
                _ = await Assert.That(await handler.ExecuteRangeAsync(sender, frame, token)).IsNull();
            }
            catch (ServerCallException error) when (proposal.Step == RangeTransferStep.Activate && string.Equals(
                                                        error.Message,
                                                        ServerOpContract.SlotTransferInProgressDetail,
                                                        StringComparison.Ordinal))
            {
                // The catalog checks the decision. The participant also validates its own applied seal.
                _ = await Assert.That(before?.Step).IsEqualTo(RangeTransferStep.Seal);
            }

            var afterPrefix = await applier.WaitForStablePrefixAsync(token, initialPrefix.Image.Applied.Index);
            _ = await Assert.That(afterPrefix.ForkReplay().Latest(proposal.Identity.Attempt)).IsEqualTo(before);
        }

        internal static async Task VerifyDefaultFenceAsync((Authority Source, Authority Target) pair, RangeTransferIdentity id, CancellationToken token)
        {
            foreach (var endpoint in new[] { pair.Source, pair.Target })
            {
                var hint = CursorWire.DirectHint(endpoint, "default", Key, id.Parent.Epoch);
                await DynamicMinorityNativeProbe.VerifyAsync(endpoint.Address, hint, "default", Key, token);
            }
        }

        private static string Neighbor(RangeTransferIdentity fresh, CancellationToken token)
        {
            string neighbor;
            var suffix = 0;
            do
            {
                token.ThrowIfCancellationRequested();
                neighbor = KeyInRange(fresh.Parent, string.Create(CultureInfo.InvariantCulture, $"neighbor-{suffix++}"));
            }
            while (RangePartitioner.Hash(neighbor) <= RangePartitioner.Hash(Key));

            return neighbor;
        }

        private static async Task<RemoveAsyncRequest> RecreateBoundaryAsync(Authority leader, string key, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var client = new CacheWireClient(channel);
            var create = new TryAddEntryAsyncRequest
            {
                CacheName = "default",
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "before-delete" } },
            };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
            var removal = new RemoveAsyncRequest { CacheName = create.CacheName, Key = key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await client.RemoveAsync(removal, cancellationToken: token)).Removed).IsTrue();
            create.OperationId = RpcOperationIdentity.New();
            create.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "after-delete" } };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
            return removal;
        }

        private static async Task ReleaseAbortedAsync(
            Authority metadata,
            (Authority Source, Authority Target) pair,
            RangeTransferRecord previous,
            RangeHandoffDriver.Peers peers,
            CancellationToken token)
        {
            var id = previous.Identity;
            var view = View(metadata);
            var freeze = await peers.ReadAsync(id.Parent.Owner, id, token);
            var seal = await peers.ReadAsync(id.Target, id, token);
            _ = await Assert.That(seal).IsEqualTo(previous);
            var invalidate = RangeHandoffProgress.ParticipantStep(view, id, freeze, seal);
            _ = await Assert.That(invalidate.Step).IsEqualTo(RangeTransferStep.Abort);
            var invalidated = await peers.AppendAsync(invalidate, false, token);
            _ = await Assert.That(await peers.ReadAsync(id.Parent.Owner, id, token)).IsEqualTo(freeze);
            await VerifyDefaultFenceAsync(pair, id, token);
            var release = RangeHandoffProgress.ParticipantStep(view, id, freeze, invalidated);
            _ = await Assert.That(release.Step).IsEqualTo(RangeTransferStep.ReleaseFence);
            var released = await peers.AppendAsync(release, false, token);
            _ = await Assert.That(released.Position.Follows(previous.Freeze)).IsTrue();
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Released, token, true);
            await CreateRace.WaitForViewsAsync(pair, View(metadata).Revision, token);
            await RejectAsync(metadata, pair.Source, freeze! with { Position = default, Freeze = default }, token);
            var releasedPrefix = await pair.Source.Committer.Applier.WaitForStablePrefixAsync(token, released.Position.Index);
            _ = await Assert.That(releasedPrefix.ForkReplay().Latest(id.Attempt)).IsEqualTo(released);
            await VerifyValueAsync(pair.Source.Address, KeyInRange(id.Parent, "before"), "source", token);
        }

        private static async Task VerifyAbortAsync(
            Authority metadata,
            (ServerApplication App, Uri Address)[] hosts,
            (Authority Source, Authority Target) pair,
            ReplicaNetworkFaults network,
            DecisionState expected,
            CancellationToken token)
        {
            var previous = expected.Seal;
            var id = previous.Identity;
            var peers = Peers(metadata);
            await ReleaseAbortedAsync(metadata, pair, previous, peers, token);

            // A cursor strictly inside the old parent leaves the neighboring key on the source.
            var boundary = HandoffBoundary.FromKey("default", "data{catalog-decision-race}"u8);
            var abandoned = await ReserveAgainAsync();
            await CursorHandoff.AdvanceToAsync(metadata, abandoned, CursorHandoff.CursorCut.Frozen, token);
            var held = await peers.ReadAsync(id.Parent.Owner, abandoned, token);
            await using var stream = await peers.ExportAsync(held!, token);
            await VerifyBadSealAsync(metadata, pair.Target, peers, (id, abandoned), (held!, stream), token);
            var fresh = await ReserveAgainAsync();
            await VerifyReplacementAsync(metadata, pair, previous, fresh, token);
            await VerifyStaleAbortAsync(metadata, hosts, pair, network, abandoned, fresh, token);
            return;

            async Task<RangeTransferIdentity> ReserveAgainAsync()
            {
                var next = await CursorHandoff.ReserveRangeAsync(metadata, id.Parent, id.Target, Guid.NewGuid(), null, boundary, token);
                var accepted = View(metadata);
                var attempt = Proof(accepted, next);
                _ = await Assert.That(attempt.Reservation).IsGreaterThan(Proof(expected.Checkpoint, id).Decision);
                _ = await Assert.That(attempt.Change.Through).IsEqualTo(boundary);
                var stale = await metadata.Committer.CommitCatalogAsync(expected.Losing, token);
                await SameDecisionAsync(attempt, stale, next);
                _ = await Assert.That(attempt.Decision).IsEqualTo(0UL);
                await CreateRace.WaitForViewsAsync(pair, stale.Revision, token);
                return next;
            }
        }

        private static async Task VerifyBadSealAsync(
            Authority metadata,
            Authority target,
            RangeHandoffDriver.Peers peers,
            (RangeTransferIdentity Original, RangeTransferIdentity Abandoned) attempts,
            (RangeTransferRecord Held, Stream Stream) export,
            CancellationToken token)
        {
            var (id, abandoned) = attempts;
            var (held, stream) = export;
            var manifest = await RangeTransferChunks.SendAsync(
                held,
                stream,
                stream.Length,
                async (sequence, bytes, __, stopping) =>
                {
                    var wrong = bytes.ToArray();
                    wrong[^1] ^= 1;
                    var chunk = new RangeTransferRecord(abandoned, default, RangeTransferStep.Chunk, held.Position, sequence, ReplicaTargetStageDigest.Hash(wrong), wrong);
                    _ = await peers.AppendAsync(chunk, false, stopping);
                },
                token);
            _ = await Assert.That(manifest.Count).IsEqualTo(1);
            var staged = await peers.ReadAsync(id.Target, abandoned, token);
            _ = await Assert.That(staged?.Step).IsEqualTo(RangeTransferStep.Chunk);
            _ = await Assert.That(staged!.Digest).IsNotEqualTo(manifest.Digest);
            var badSeal = new RangeTransferRecord(abandoned, default, RangeTransferStep.Seal, held.Position, manifest.Count, manifest.Digest);
            var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                target.Committer.CommitRangeTransferAsync(badSeal, token, target.Term),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                token);
            _ = await Assert.That(refusal.Message).IsEqualTo(ServerOpContract.SlotTransferInProgressDetail);
            _ = await Assert.That(await peers.ReadAsync(id.Target, abandoned, token)).IsEqualTo(staged);
            var pending = View(metadata);
            _ = await Assert.That(Proof(pending, abandoned).Decision).IsEqualTo(0UL);
            var driver = new RangeHandoffDriver(new RangeBatchScheduler(TimeProvider.System), metadata.App.Services.Require<CatalogHostState>().LocalNodeId, peers);
            _ = await Assert.That(await driver.AdvanceAsync(pending, RangeHandoffWorker.Pending(pending), token)).IsTrue();
            var cancelled = Proof(View(metadata), abandoned);
            _ = await Assert.That(cancelled is { Aborted: true, Ready: null, Published: 0 }).IsTrue();
            await CursorHandoff.AdvanceToAsync(metadata, abandoned, CursorHandoff.CursorCut.Released, token, true);
        }

        private static void VerifyInvalidActivation(RangeTransferRecord future)
        {
            try
            {
                _ = future.Encode();
            }
            catch (InvalidDataException)
            {
                return;
            }

            throw new InvalidOperationException("A future seal term must be rejected during encoding.");
        }

        private static async Task VerifyRecreationAsync(Authority elected, RemoveAsyncRequest removal, CancellationToken token)
        {
            await VerifyValueAsync(elected.Address, removal.Key, "after-delete", token);
            using var channel = CreateBinaryChannel(elected.Address);
            var client = new CacheWireClient(channel);
            _ = await Assert.That((await client.RemoveAsync(removal, cancellationToken: token)).Removed).IsTrue();
            await VerifyValueAsync(elected.Address, removal.Key, "after-delete", token);
        }

        private static async Task VerifyReplacementAsync(
            Authority metadata,
            (Authority Source, Authority Target) pair,
            RangeTransferRecord previous,
            RangeTransferIdentity fresh,
            CancellationToken token)
        {
            var id = previous.Identity;
            var epoch = id.Parent.Epoch;
            await CreateRace.VerifyAsync(pair, ("resized-attempt", epoch, epoch), (true, null), KeyInRange(id.Parent, "resized"), null, token);
            await VerifyValueAsync(pair.Source.Address, Key, "catalog-ready", token);
            var current = await SealAsync(metadata, pair, fresh, token);
            _ = await Assert.That(current.Position).IsNotEqualTo(previous.Position);
            _ = await Assert.That(current.Freeze).IsNotEqualTo(previous.Freeze);
            await CursorHandoff.AdvanceToAsync(metadata, fresh, CursorHandoff.CursorCut.Decided, token);
            var decided = View(metadata);
            var proof = Proof(decided, fresh);
            await CreateRace.WaitForViewsAsync(pair, decided.Revision, token);
            var future = new RangeTransferRecord(
                fresh,
                new HandoffLogPosition(pair.Target.Committer.Applier.AppliedIndex + 1, pair.Target.Term),
                RangeTransferStep.Activate,
                current.Freeze,
                current.Sequence,
                current.Digest,
                Seal: current.Position with { Term = pair.Target.Term + 1 },
                Decision: new HandoffLogPosition(proof.Decision, proof.DecisionTerm));
            VerifyInvalidActivation(future);

            foreach (var mixed in new[]
                     {
                         current with { Freeze = previous.Freeze },
                         current with { Position = previous.Position },
                         current with { Position = current.Position with { Index = current.Position.Index - 1 } },
                         current with { Freeze = current.Freeze with { Term = current.Freeze.Term + 1 } },
                         previous,
                     })
            {
                await RejectAsync(
                    metadata,
                    pair.Target,
                    new RangeTransferRecord(
                        fresh,
                        default,
                        RangeTransferStep.Activate,
                        mixed.Freeze,
                        current.Sequence,
                        mixed.Digest,
                        Seal: mixed.Position,
                        Decision: new HandoffLogPosition(proof.Decision, proof.DecisionTerm)),
                    token);
            }

            await VerifyDefaultFenceAsync(pair, fresh, token);
            var rejected = await metadata.Committer.CommitCatalogAsync(Command(decided, new RangeCatalogCommand(RangeCatalogAction.Abort, decided.Revision, proof.Change)), token);
            await SameDecisionAsync(proof, rejected, fresh);
            await CursorHandoff.AdvanceToAsync(metadata, fresh, CursorHandoff.CursorCut.Released, token);
        }

        private static async Task VerifyStaleAbortAsync(
            Authority metadata,
            (ServerApplication App, Uri Address)[] hosts,
            (Authority Source, Authority Target) pair,
            ReplicaNetworkFaults network,
            RangeTransferIdentity old,
            RangeTransferIdentity fresh,
            CancellationToken token)
        {
            var approved = View(metadata);
            var prefix = Proof(approved, fresh);
            var abandoned = Proof(approved, old);
            _ = await Assert.That(prefix.Published).IsGreaterThan(abandoned.Decision);
            _ = await Assert.That(prefix.Change.Through).IsEqualTo(abandoned.Change.Through);
            await CreateRace.WaitForViewsAsync(pair, approved.Revision, token);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(approved, "default", Key, out var owner)).IsTrue();
            _ = await Assert.That(owner.Attempt).IsEqualTo(fresh.Attempt);
            var hint = owner.Hint(fresh.Cluster, pair.Target.Term);
            const string value = "acknowledged-after-new-activation";
            using var channel = CreateBinaryChannel(pair.Target.Address);
            var set = CreateWrite(Key);
            set.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } };
            _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, set, SetAsyncResponse.Parser, token);

            var neighbor = Neighbor(fresh, token);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(approved, "default", neighbor, out var retained)).IsTrue();
            _ = await Assert.That(retained.Parent.Owner).IsEqualTo(fresh.Parent.Owner);
            var removal = await RecreateBoundaryAsync(pair.Source, neighbor, token);
            var sourceId = pair.Source.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var isolation = network.HoldAppend(sourceId, pair.Source.Committer.GroupId, RpcOperationIdentity.New());
            isolation.Isolate();
            var elected = await FindLeaderAsync(hosts, pair.Source.Committer.GroupId, pair.Source.App, token);
            _ = await Assert.That(elected.Term).IsGreaterThan(pair.Source.Term);
            await WaitForCatalogAsync(elected, approved.Revision, token);
            _ = await TransferRunner.CompactCommittedPrefixAsync(elected, token);
            await VerifyRecreationAsync(elected, removal, token);
            foreach (var participant in new[] { elected, pair.Target })
            {
                var priorPrefix = await participant.Committer.Applier.WaitForStablePrefixAsync(token);
                var prior = priorPrefix.ForkReplay().Latest(old.Attempt)!;
                _ = await Assert.That(prior.Step).IsEqualTo(participant == elected ? RangeTransferStep.ReleaseFence : RangeTransferStep.Abort);
                await RejectAsync(metadata, participant, prior with { Position = default }, token);
            }

            var stale = CursorWire.DirectHint(elected, "default", Key, fresh.Parent.Epoch);
            await DynamicMinorityNativeProbe.VerifyAsync(elected.Address, stale, "default", Key, token);
            var unchanged = await metadata.Committer.CommitCatalogAsync(
                Command(approved, new RangeCatalogCommand(RangeCatalogAction.Abort, approved.Revision, abandoned.Change)),
                token);
            await SameDecisionAsync(prefix, unchanged, fresh);
            var get = new GetValueAsyncRequest { CacheName = set.CacheName, Key = Key };
            var served = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That((served.Found, served.Value?.StringValue)).IsEqualTo((true, value));
        }
    }
}
