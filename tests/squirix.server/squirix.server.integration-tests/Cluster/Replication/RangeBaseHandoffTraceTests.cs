using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using NextAction = Squirix.Server.Node.Services.RangeHandoffProgress.Action;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Projects applied catalog and participant records. This harness supplies log positions, not election evidence.</summary>
public sealed class RangeBaseHandoffTraceTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, 1UL << 63, Source, 1);
    private static readonly RangeRoute Neighbor = new(Id(5), 1UL << 63, RangeBoundaryCodec.EndOfSpace, Target, 1);
    private static readonly RangeRoute Successor = Parent with { Id = Id(6), Owner = Target, Epoch = 2 };
    private static readonly RangeChange Change = new(Id(7), Id(8), 1, 1, [Parent], [Successor]);

    /// <summary>Restart at the sealed prefix. A competing decision, foreign proof or truncated trace cannot succeed.</summary>
    /// <param name="abort">Which terminal catalog command wins.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReconcileAfterSeal(bool abort, CancellationToken token)
    {
        var catalog = Create();
        var id = RangeHandoffProof.Identity(Cluster, Change);
        var trace = new Projection();
        var source = trace.Restore(new RangeGroupImage(Cluster, Source, 1, new HandoffLogPosition(2, 2), [Parent], [new RangeRejectionFloor(0, Parent.End, -1)], [], []), 2);
        var target = trace.Restore(new RangeGroupImage(Cluster, Target, 1, new HandoffLogPosition(2, 2), [Neighbor], [new RangeRejectionFloor(Neighbor.Start, Neighbor.End, -1)], [], []), 2);
        catalog = await ReserveAsync(trace, catalog);

        var freeze = RangeHandoffProgress.ParticipantStep(catalog, id, null, null) with { Position = new HandoffLogPosition(3, 2), Freeze = new HandoffLogPosition(3, 2) };
        freeze = trace.Append(catalog, source, freeze);
        var receipt = CreateReceipt();
        _ = await Assert.That(RangePartitioner.Hash("abc") < Parent.End).IsTrue();
        await using var payload = new MemoryStream(RangeRetryCheckpoint.Pack([new RangeRejectionFloor(Parent.Start, Parent.End, 5)], [receipt]));
        await using var stage = new MemoryStream();
        var receiver = new RangeTransferChunks(freeze, stage);
        var history = new List<ReadOnlyMemory<byte>>();
        var manifest = await RangeTransferChunks.SendAsync(
            freeze,
            payload,
            payload.Length,
            async (sequence, bytes, digest, cancellation) =>
        {
            var chunk = new RangeTransferRecord(id, new HandoffLogPosition(3, 2), RangeTransferStep.Chunk, freeze.Position, sequence, digest, bytes);
            await receiver.AppendAsync(chunk, chunk.Position, cancellation);
            history.Add(chunk.Encode());
            _ = trace.Append(catalog, target, chunk);
        },
            token);
        var seal = new RangeTransferRecord(id, new HandoffLogPosition(4, 2), RangeTransferStep.Seal, freeze.Position, manifest.Count, manifest.Digest, Seal: new HandoffLogPosition(4, 2));
        await receiver.VerifyAsync(manifest, seal, seal.Position, token);
        history.Add(seal.Encode());
        seal = trace.Append(catalog, target, seal);

        var stale = RangeHandoffProgress.CatalogStep(catalog, id, freeze, seal, manifest);
        catalog = trace.RestoreCatalog(catalog, 2);
        target = trace.Restore(new RangeGroupImage(Cluster, Target, 1, seal.Position, [Neighbor], [new RangeRejectionFloor(Neighbor.Start, Neighbor.End, -1)], [], [.. history]), 3);
        seal = target.Latest(id.Attempt)!;
        _ = await Assert.That(RangeHandoffProgress.Next(catalog, id, freeze, seal with { Identity = id with { Attempt = Id(11) } }, manifest)).IsEqualTo(NextAction.Wait);
        _ = await Assert.That(RangeHandoffProgress.Next(catalog, id, freeze, seal, manifest with { Digest = ReplicaTargetStageDigest.Empty })).IsEqualTo(NextAction.Wait);
        _ = await Assert.That(RangeHandoffProgress.Next(catalog, id, freeze, seal, manifest with { Freeze = new HandoffLogPosition(3, 1) })).IsEqualTo(NextAction.Wait);

        var cancel = new RangeCatalogCommand(RangeCatalogAction.Abort, catalog.Revision, Change);
        catalog = trace.Commit(catalog, abort ? cancel : RangeHandoffProgress.CatalogStep(catalog, id, freeze, seal, manifest), 2);
        var loser = abort ? stale : cancel;
        _ = await Assert.That(RangeDecisionLedger.Apply(catalog, loser, catalog.Revision + 1, 2) == catalog).IsTrue();
        _ = await Assert.That(RangeDecisionLedger.Apply(catalog, loser with { ExpectedRevision = catalog.Revision }, catalog.Revision + 1, 2) == catalog).IsTrue();
        if (!abort)
        {
            // A seal and a digest alone cannot restore the stage. Rebuild only from the retained target prefix.
            await stage.DisposeAsync();
            await VerifyRecoveryAsync(catalog, freeze, manifest, history, receipt.OperationId, token);
        }

        await FinishAsync(catalog, trace, source, target, (freeze, seal), manifest, abort);
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var groups = new CatalogGroupDirectory([Placement(Source, Id(15), 2), Placement(Target, Id(16), 4)], membership, 8);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Cluster, 8, membership) { Groups = groups, Ranges = new RangeCatalogState(8, [Parent, Neighbor], metadata) };
    }

    private static GroupIdempotencyRecord CreateReceipt() => new(
        "cache",
        "00000000000a70008000000000000000",
        Encoding.UTF8.GetBytes("identity"),
        Encoding.UTF8.GetBytes("acknowledged-result"),
        GroupRecordKind.UserMutation,
        DateTime.UnixEpoch,
        DateTime.UnixEpoch,
        2,
        2)
    {
        RoutingKey = Encoding.UTF8.GetBytes("abc"),
    };

    private static async Task FinishAsync(
        CatalogCheckpoint catalog,
        Projection trace,
        RangeTransferReplay source,
        RangeTransferReplay target,
        (RangeTransferRecord Freeze, RangeTransferRecord Seal) records,
        RangeTransferManifest manifest,
        bool abort)
    {
        var (freeze, seal) = records;
        var id = freeze.Identity;
        _ = await Assert.That(RangeHandoffProgress.Next(catalog, id, freeze, seal, manifest)).IsEqualTo(abort ? NextAction.AbortTarget : NextAction.Activate);
        var applied = trace.Append(catalog, target, RangeHandoffProgress.ParticipantStep(catalog, id, freeze, seal) with { Position = new HandoffLogPosition(5, 3) });
        if (!abort)
        {
            catalog = trace.Commit(catalog, RangeHandoffProgress.CatalogStep(catalog, id, freeze, applied, manifest), 2);
            applied = trace.Append(catalog, target, RangeHandoffProgress.ParticipantStep(catalog, id, freeze, applied) with { Position = new HandoffLogPosition(6, 3) });
        }

        var cleanup = trace.Append(catalog, source, RangeHandoffProgress.ParticipantStep(catalog, id, freeze, applied) with { Position = new HandoffLogPosition(4, 2) });
        catalog = trace.Commit(catalog, RangeHandoffProgress.CatalogStep(catalog, id, cleanup, applied, manifest), 2);
        _ = await Assert.That(RangeHandoffProgress.Next(catalog, id, cleanup, applied, manifest)).IsEqualTo(NextAction.Done);
        _ = await Assert.That(RangeHandoffProof.Matches(RangeHandoffProof.Find(catalog, id)!, freeze, true)).IsFalse();
        _ = await Assert.That(catalog.Ranges!.Routes[0]).IsEqualTo(abort ? Parent : Successor);
        _ = await Assert.That(catalog.Ranges.Routes[1]).IsEqualTo(Neighbor);
        await trace.VerifyAsync(abort, manifest.Digest);
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Id(name[0]),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogGroupPlacement Placement(Guid group, Guid operation, ulong revision) => new(
        new CatalogGroupPlan(operation, group, "a", ["a", "b", "c"]),
        revision,
        new CatalogGroupProof(group, operation, 2, 2, 1),
        revision + 1);

    private static async Task<CatalogCheckpoint> ReserveAsync(Projection trace, CatalogCheckpoint catalog)
    {
        var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, catalog.Revision, Change);
        catalog = trace.Commit(catalog, reserve, 1);
        var competing = Change with { Attempt = Id(10), Plan = Id(11), Successors = [Successor with { Id = Id(12) }] };
        var duplicate = reserve with { Change = competing, ExpectedRevision = catalog.Revision };
        _ = await Assert.That(RangeDecisionLedger.Apply(catalog, duplicate, catalog.Revision + 1, 1) == catalog).IsTrue();
        return catalog;
    }

    private static async Task VerifyRecoveryAsync(
        CatalogCheckpoint catalog,
        RangeTransferRecord freeze,
        RangeTransferManifest manifest,
        List<ReadOnlyMemory<byte>> history,
        string operationId,
        CancellationToken token)
    {
        var id = freeze.Identity;
        await using var rebuilt = new MemoryStream();
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest, rebuilt, token)).IsFalse();
        _ = await Assert.That(RangeHandoffProgress.Next(catalog, id, freeze, null, manifest)).IsEqualTo(NextAction.Wait);
        var recovery = new RangeTransferChunks(freeze, rebuilt);
        foreach (var frame in history)
        {
            var entry = RangeTransferRecord.Decode(frame.Span);
            if (entry.Step == RangeTransferStep.Chunk)
                await recovery.AppendAsync(entry, entry.Position, token);
            else
                await recovery.VerifyAsync(manifest, entry, entry.Position, token);
        }

        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(rebuilt.ToArray(), out var floors, out var receipts)).IsTrue();
        _ = await Assert.That(floors[0]).IsEqualTo(new RangeRejectionFloor(Parent.Start, Parent.End, 5));
        _ = await Assert.That(receipts.Length).IsEqualTo(1);
        _ = await Assert.That(receipts[0].OperationId).IsEqualTo(operationId);
        _ = await Assert.That(receipts[0].OutcomePayload.Span.SequenceEqual("acknowledged-result"u8)).IsTrue();
    }

    private sealed class Projection
    {
        private readonly List<RangeGeometryEvent> _events = [];

        internal RangeTransferRecord Append(CatalogCheckpoint state, RangeTransferReplay log, RangeTransferRecord record)
        {
            var decision = RangeHandoffProof.Find(state, record.Identity) ?? ThrowHelper.Throw<RangeDecision>(new InvalidDataException("No reservation."));
            if (!RangeHandoffProof.Matches(decision, record, true))
                throw new InvalidDataException("The live proof does not match the catalog.");

            log.Append(record.Encode(), record.Position);
            var actual = log.Latest(record.Identity.Attempt)!;
            GeometryStep? step = actual.Step switch
            {
                RangeTransferStep.Freeze => GeometryStep.Fence,
                RangeTransferStep.Seal => GeometryStep.Seal,
                RangeTransferStep.Activate => GeometryStep.Activate,
                RangeTransferStep.Retire => GeometryStep.Release,
                RangeTransferStep.ReleaseFence => GeometryStep.Unfreeze,
                RangeTransferStep.Publish or RangeTransferStep.Chunk or RangeTransferStep.Abort => null,
                _ => throw new InvalidDataException("Unknown participant event."),
            };
            if (step is { } action)
            {
                _events.Add(
                    new RangeGeometryEvent(
                        _events.Count + 1,
                        action,
                        actual.Group,
                        1,
                        Plan(decision.Change),
                        Term: log.Last.Term,
                        Applied: log.Last.Index,
                        Recoverable: log.Pins(log.Last.Index)));
            }

            return actual;
        }

        internal CatalogCheckpoint Commit(CatalogCheckpoint state, RangeCatalogCommand command, ulong term)
        {
            var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, term);
            var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
            state.ValidateSuccessor(restored);
            var record = restored.Ranges!.Metadata.Decisions[0];
            var step = restored.Revision switch
            {
                var i when i == record.Reservation => GeometryStep.Reserve,
                var i when i == record.Decision => record.Aborted ? GeometryStep.Abort : GeometryStep.Decide,
                var i when i == record.Published => GeometryStep.Publish,
                var i when i == record.Released => GeometryStep.Finish,
                _ => throw new InvalidDataException("Missing committed catalog event."),
            };
            _events.Add(new RangeGeometryEvent(_events.Count + 1, step, RangeGeometryTrace.Catalog, 1, Plan(record.Change), Term: term, Applied: restored.Revision));
            return restored;
        }

        internal RangeTransferReplay Restore(RangeGroupImage image, ulong term)
        {
            var recovered = RangeGroupImage.Unpack(image.Pack()).Restore();
            Recovered(image.Group, term, recovered.Last.Index);
            return recovered;
        }

        internal CatalogCheckpoint RestoreCatalog(CatalogCheckpoint state, ulong term)
        {
            var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(state));
            Recovered(RangeGeometryTrace.Catalog, term, recovered.Revision);
            return recovered;
        }

        internal async Task VerifyAsync(bool abort, string digest)
        {
            GeometrySpan[] initial = [Span(in Parent), Span(in Neighbor)];
            var expected = new RangeTraceManifest(Cluster, Id(17), "base-range", abort ? 14 : 16, "seal-reload");
            var frames = _events.ConvertAll(e => new RangeTraceFrame<RangeGeometryEvent>(
                1,
                Cluster,
                Id(17),
                "base-range",
                int.CreateChecked(e.Sequence),
                Change.Attempt,
                digest,
                e is { Step: GeometryStep.Recover, Term: 3 } ? "seal-reload" : null,
                e));
            _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(initial).Observe)).IsNull();
            _ = await Assert.That(RangeGeometryTrace.Replay(initial, _events, expected.Count, true)).IsTrue();
            frames.RemoveAt(frames.Count - 1);
            _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(initial).Observe)?.Reason).IsEqualTo("Truncated history");
        }

        private static GeometryPlan Plan(RangeChange change) => new(
            change.Attempt,
            GeometryAction.Move,
            Span(change.Parents[0]),
            null,
            Span(change.Successors[0]),
            null,
            change.SourceConfiguration,
            change.TargetConfiguration);

        private static GeometrySpan Span(in RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        private void Recovered(Guid group, ulong term, ulong index)
        {
            _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Crash, group, 1));
            _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Recover, group, 1, Term: term, Applied: index, Recoverable: true));
        }
    }
}
