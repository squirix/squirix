using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

internal static partial class CatalogHandoffHost
{
    internal static async Task<RangeTransferIdentity> MoveRangeAsync(
        ServerApplication app, Uri address, ReplicaGroupCommitter committer, RangeRoute parent, Guid target, CancellationToken token)
    {
        var leader = new Authority(app, address, committer, committer.Tenure!.Term);
        var id = await CursorHandoff.ReserveRangeAsync(leader, parent, target, Guid.NewGuid(), null, null, token);
        await CursorHandoff.AdvanceToAsync(leader, id, CursorHandoff.CursorCut.Released, token);
        return id;
    }

    private static partial class CursorHandoff
    {
        internal enum CursorCut
        {
            Frozen = 0,
            Sealed = 1,
            Decided = 2,
            Activated = 3,
            Confirmed = 4,
            Released = 5,
        }

        internal static async Task<RangeTransferIdentity> ReserveRangeAsync(
            Authority metadata, RangeRoute parent, Guid target, Guid plan, HandoffBoundary? after, HandoffBoundary? through, CancellationToken token)
        {
            var state = State(metadata);
            var successor = parent with { Id = Guid.NewGuid(), Epoch = parent.Epoch + 1, Owner = target };
            var change = new RangeChange(
                plan,
                Guid.NewGuid(),
                RangeDecisionLedger.Configuration(state, parent.Owner),
                RangeDecisionLedger.Configuration(state, target),
                [parent],
                [successor])
            { After = after, Through = through };
            var command = new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                state.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
            var reserved = await metadata.Committer.CommitCatalogAsync(command, token);
            var id = RangeHandoffProof.Identity(state.ClusterId, change);
            _ = await Assert.That(Proof(reserved, id).Reservation).IsGreaterThan(state.Revision);
            return id;
        }

        internal static async Task AdvanceToAsync(Authority metadata, RangeTransferIdentity id, CursorCut stop, CancellationToken token, bool expectAbort = false)
        {
            using var timing = new StageTiming($"transfer-{stop}");
            var services = metadata.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var progress = new TransferProgress();
            var peers = progress.Track(ConnectParticipants(services).RangePeers(catalog, services.Require<ReplicaGroupCommitters>(), null));
            var driver = new RangeHandoffDriver(new RangeBatchScheduler(TimeProvider.System), catalog.LocalNodeId, peers);
            try
            {
                await catalog.WaitUntilValueAsync(AdvanceOnceAsync, TimeSpan.FromSeconds(30), token);
            }
            catch (TimeoutException error)
            {
                var state = catalog.Current;
                var proof = RangeHandoffProof.Find(state, id);
                throw new TimeoutException(
                    $"Transfer {id.Attempt:N} waiting for {stop} on {catalog.LocalNodeId} revision={state?.Revision} " +
                    $"authority={metadata.Committer.Tenure?.Authorized} decision={proof?.Decision} published={proof?.Published} released={proof?.Released} {progress}",
                    error);
            }

            async ValueTask<bool> AdvanceOnceAsync(CatalogHostState host, CancellationToken stopping)
            {
                var state = host.Current!;
                var proof = Proof(state, id);
                if (proof.Aborted != expectAbort)
                    throw new InvalidDataException("Unexpected abort of the cursor handoff.");
                if (stop == CursorCut.Released && proof.Released != 0)
                    return true;
                if (stop == CursorCut.Decided && proof.Decision != 0)
                    return true;

                try
                {
                    progress.Begin("read-participants");
                    if (await ReachedParticipantAsync(peers, id, proof, stop, stopping))
                        return true;

                    _ = await driver.AdvanceAsync(state, RangeHandoffWorker.Pending(state), stopping);
                }
                catch (Exception error) when (CatalogHandoffWorker.Retryable(error))
                {
                    progress.Retry(state.Revision, error);
                }

                return false;
            }
        }

        private static async Task<bool> ReachedParticipantAsync(
            RangeHandoffDriver.Peers peers, RangeTransferIdentity id, RangeDecision proof, CursorCut stop, CancellationToken stopping)
        {
            if (stop == CursorCut.Activated && proof.Decision != 0 && proof.Published == 0 &&
                (await peers.ReadAsync(id.Target, id, stopping))?.Step == RangeTransferStep.Activate)
                return true;

            if (stop == CursorCut.Confirmed && proof.Published != 0 &&
                (await peers.ReadAsync(id.Target, id, stopping))?.Step == RangeTransferStep.Publish)
                return true;

            if (stop is not (CursorCut.Frozen or CursorCut.Sealed))
                return false;
            var group = stop == CursorCut.Frozen ? id.Parent.Owner : id.Target;
            var step = stop == CursorCut.Frozen ? RangeTransferStep.Freeze : RangeTransferStep.Seal;
            return (await peers.ReadAsync(group, id, stopping))?.Step == step;
        }

        private static CatalogCheckpoint State(Authority leader) =>
            leader.App.Services.Require<CatalogHostState>().Current!;

        private static RangeDecision Proof(CatalogCheckpoint state, RangeTransferIdentity id) =>
            RangeHandoffProof.Find(state, id) ?? Utils.ThrowHelper.Throw<RangeDecision>(new InvalidDataException("The exact range attempt is absent."));

        private static async Task DecideTailAsync(
            Authority metadata, (Authority Source, Authority Target) pair, CursorState state, CancellationToken token)
        {
            await AdvanceToAsync(metadata, state.Tail, CursorCut.Sealed, token);
            var sealedTail = await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, state.Tail.Target, state.Tail, token);
            _ = await Assert.That(sealedTail!.Step).IsEqualTo(RangeTransferStep.Seal);
            _ = await Assert.That(sealedTail.Sequence).IsEqualTo(1);
            _ = await Assert.That(sealedTail.Freeze).IsEqualTo(state.Freeze.Position);
            var prior = State(metadata);
            _ = await Assert.That(Proof(prior, state.Tail).Decision).IsEqualTo(0UL);
            await VerifyFencedAsync(pair, state, token);
            await ReadPrefixAsync(pair.Target, state.Keys.Prefix, state.Prefix.Attempt, token);
            var prefix = Proof(prior, state.Prefix);
            await RejectStaleActivationAsync(prefix.Decision, prefix.DecisionTerm);
            await RejectStaleActivationAsync(prior.Revision + 1, metadata.Term);

            // v2 binds the decision to the exact attempt. A later revision cannot reopen the prefix.
            var target = pair.Target.App.Services.Require<CatalogHostState>();
            var delayed = ReplayAfterRevisionAsync();
            _ = await Assert.That(target.PublishedRevision.PendingTargets).IsEqualTo(1);
            await AdvanceToAsync(metadata, state.Tail, CursorCut.Decided, token);
            var chosen = State(metadata);
            var decision = Proof(chosen, state.Tail);
            await delayed;
            _ = await Assert.That(target.PublishedRevision.PendingTargets).IsEqualTo(0);
            _ = await Assert.That(decision.Published).IsEqualTo(0UL);
            _ = await Assert.That(decision.Barrier!.Value).IsEqualTo(state.Freeze.Position);
            _ = await Assert.That(decision.Ready!.Value).IsEqualTo(sealedTail.Position);
            _ = await Assert.That(decision.Digest).IsEqualTo(sealedTail.Digest);
            await CreateRace.WaitForViewsAsync(pair, chosen.Revision, token);
            await VerifyFencedAsync(pair, state, token);
            await ReadPrefixAsync(pair.Target, state.Keys.Prefix, state.Prefix.Attempt, token);
            return;

            async Task ReplayAfterRevisionAsync()
            {
                await target.PublishedRevision.WaitAsync(prior.Revision + 1, token);
                await RejectStaleActivationAsync(prior.Revision + 1, metadata.Term);
            }

            Task RejectStaleActivationAsync(ulong revision, ulong term)
            {
                return RejectActivationAsync(metadata, pair.Target, state.Prefix, prefix, (revision, term), token);
            }
        }

        private static async Task RejectActivationAsync(
            Authority metadata,
            Authority target,
            RangeTransferIdentity identity,
            RangeDecision prefix,
            (ulong Revision, ulong Term) decision,
            CancellationToken token)
        {
            var record = new RangeTransferRecord(
                identity,
                default,
                RangeTransferStep.Activate,
                prefix.Barrier!.Value,
                1,
                prefix.Digest!,
                Seal: prefix.Ready,
                Decision: new HandoffLogPosition(decision.Revision, decision.Term));
            var frame = new RangePeerFrame
            {
                Action = RangePeerAction.Append,
                Group = identity.Target,
                Identity = identity,
                Record = record,
                Term = target.Term,
            };
            _ = await Assert.That(frame.IsRequest()).IsTrue();
            var handler = target.App.Services.Require<IRangeHandoffHandler>();
            var sender = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            _ = await Assert.That(await handler.ExecuteRangeAsync(sender, frame, token)).IsNull();
        }

        private static async Task VerifyCursorAsync(CatalogCheckpoint before, CatalogCheckpoint current, CursorState state)
        {
            _ = await Assert.That(current.ClusterId).IsEqualTo(before.ClusterId);
            _ = await Assert.That(current.Ranges!.Routes[1]).IsEqualTo(state.Tail.Parent);
            _ = await Assert.That(current.Ranges.Metadata.Overlays.Length).IsEqualTo(1);
            _ = await Assert.That(current.Ranges.Metadata.Overlays[0]).IsEqualTo(RangeBatchLedger.Overlay(Proof(before, state.Prefix)));
            foreach (var id in new[] { state.Prefix, state.Tail })
            {
                var prior = Proof(before, id);
                var restored = Proof(current, id);
                _ = await Assert.That(restored.Change.SameAs(prior.Change)).IsTrue();
                _ = await Assert.That(restored with { Change = prior.Change }).IsEqualTo(prior);
            }
        }
    }
}
