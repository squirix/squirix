using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeMutationSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantGrantTests
{
    /// <summary>Checks that split uses distinct hashes within owner barrier.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task OwnerBarrierSplitsDistinctHashes(CancellationToken token)
    {
        using var data = new TempDirectory("range-split-check");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        await AddAsync("cache", "one");
        await AddAsync("other", "one");
        _ = await Assert.That(await payload.HasDistinctHashesAsync(Parent, 2, token)).IsFalse();
        await AddAsync("cache", "two");
        _ = await Assert.That(await payload.HasDistinctHashesAsync(Parent, 2, token)).IsTrue();
        _ = await Assert.That(await payload.HasDistinctHashesAsync(Parent, 1, token)).IsFalse();
        _ = await Assert.That(await payload.HasDistinctHashesAsync(Parent with { Owner = Guid.NewGuid() }, 2, token)).IsFalse();
        var boundary = Math.Max(RangePartitioner.Hash("one"), RangePartitioner.Hash("two"));
        _ = await Assert.That(await payload.HasDistinctHashesAsync(Parent with { End = boundary }, 2, token)).IsFalse();
        _ = await Assert.That(await payload.HasDistinctHashesAsync(Parent with { Start = boundary }, 2, token)).IsFalse();
        return;

        async Task AddAsync(string scope, string name)
        {
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText(name), 1)
                .WithReplicaOrigin(new ReplicaEntryOrigin(Source.GroupId, 1));
            inventory.Set(new SlotKey(scope, name), new SlotEntry<SlotValue>(SlotValue.FromText(name)), token);
            await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey(scope, name), entry, null, (true, null), token);
        }
    }

    /// <summary>A frozen tuple stays exportable across unrelated writes, but not across a reload of the same WAL position.</summary>
    /// <param name="restore">Reload the frozen prefix instead of applying an adjacent removal.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The expected export boundary was skipped.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ExportDetectsRestoreNotAdjacentWrite(bool restore, CancellationToken token)
    {
        using var root = new TempDirectory("range-progress");
        using var data = new TempDirectory("range-progress-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        await ExportChecks.SeedExportAsync(inventory, harness, token);

        var change = RangePartitioner.Hash("held") < RangePartitioner.Hash("gone")
            ? Change with { Through = HandoffBoundary.FromKey("cache", "held"u8) }
            : Change with { After = HandoffBoundary.FromKey("cache", "gone"u8) };
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, change) };
        var catalog = Catalog(new RangeDecision(change, 6));
        using var resume = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reader = new PausedRangeReader(harness.Physical.RawReader, entered, resume);
        var payload = new RangeTransferPayload(inventory.RangeKeys(), reader, harness.Cache);
        var participant = new RangeParticipant(
            ClusterId,
            Source.GroupId,
            () => catalog,
            payload,
            static (_, _) => throw new InvalidOperationException("Unexpected source activation."));
        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);
        _ = await participant.RestoreAsync(log, 1, token);
        await AppendAsync(log, freeze, token);
        var pinned = await participant.ApplyAsync(freeze, token);
        _ = await log.AdvanceAppliedAsync(2, token);
        _ = await Assert.That(pinned.Covers(ClusterId, 2, 1, 2, "cache", "held")).IsFalse();
        _ = await Assert.That(pinned.Covers(ClusterId, 2, 1, 2, "cache", "gone")).IsTrue();

        var pending = Task.Run(() => participant.ExportAsync(freeze, token), token);
        try
        {
            if (await Task.WhenAny(entered.Task, pending).WaitAsync(token) == pending)
            {
                await using var unexpected = await pending;
                throw new InvalidOperationException("Export skipped the frozen entry.");
            }

            if (restore)
            {
                var replacement = await participant.RestoreAsync(log, 2, token);
                _ = await Assert.That(replacement!.Image.Applied).IsEqualTo(pinned.Image.Applied);
                _ = await Assert.That(ReferenceEquals(replacement, pinned)).IsFalse();
            }
            else
            {
                await ExportChecks.ApplyAdjacentAsync(registry, log, participant, harness, token);
            }
        }
        finally
        {
            resume.Set();
        }

        await ExportChecks.VerifyExportAsync(restore, pending, freeze, participant, token);
    }

    private static class ExportChecks
    {
        internal static async Task VerifyExportAsync(
            bool restore,
            Task<Stream> pending,
            RangeTransferRecord freeze,
            RangeParticipant participant,
            CancellationToken token)
        {
            if (restore)
            {
                try
                {
                    await using var unexpected = await pending;
                    throw new InvalidOperationException("A previous generation returned a successful export after restore.");
                }
                catch (ServerCallException error)
                {
                    _ = await Assert.That(error.Message).IsEqualTo(ServerOpContract.SlotTransferInProgressDetail);
                    return;
                }
            }

            await using var stream = await pending;
            var manifest = await RangeTransferChunks.SendAsync(
                freeze,
                stream,
                stream.Length,
                static (_, _, _, _) => ValueTask.CompletedTask,
                token);
            _ = await Assert.That(manifest.Count).IsEqualTo(1);
            var activation = new RangeTransferRecord(
                freeze.Identity,
                new HandoffLogPosition(4, 2),
                RangeTransferStep.Activate,
                Cut,
                manifest.Count,
                manifest.Digest,
                Seal: new HandoffLogPosition(3, 2),
                Decision: new HandoffLogPosition(8, 3));
            var metadata = await RangeTransferPayload.ReadMetadataAsync(manifest, activation, stream, token);
            _ = await Assert.That(metadata.Receipts.Length).IsEqualTo(0);
            _ = await Assert.That(stream.Position).IsLessThan(stream.Length);
            await using var retry = await participant.ExportAsync(freeze, token);
            _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest, retry, token)).IsTrue();
        }

        internal static async Task ApplyAdjacentAsync(
            ReplicaGroupRegistry registry,
            IFollowerLog log,
            RangeParticipant participant,
            FusedWriteHarness harness,
            CancellationToken token)
        {
            var removal = Removal(3);
            _ = await Assert.That(await TryAppendAsync(registry, new RangeMutationCodec(ClusterId, Parent, 1), removal, token)).IsTrue();
            _ = await log.AdvanceCommitAsync(3, token);
            var entry = (await log.ReadEntriesAsync(3, 1, token)).Entries[0];
            var next = await participant.ApplyMutationAsync(entry, harness.Cache, null, token);
            _ = await log.AdvanceAppliedAsync(3, token);
            _ = await Assert.That(next.Image.Receipts.Length).IsEqualTo(1);
            _ = await Assert.That(next.Image.Receipts[0].OperationId).IsEqualTo(removal.OperationId);
            _ = await Assert.That(next.Image.Receipts[0].RoutingKey.Span.SequenceEqual("gone"u8)).IsTrue();
            _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(new CacheKey("cache", "gone"), token)).IsNull();
        }

        internal static async Task SeedExportAsync(NodeCache<SlotValue> inventory, FusedWriteHarness harness, CancellationToken token)
        {
            foreach (var name in new[] { "held", "gone" })
            {
                var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText(name), 1)
                    .WithReplicaOrigin(new ReplicaEntryOrigin(Source.GroupId, 1));
                inventory.Set(new SlotKey("cache", name), new SlotEntry<SlotValue>(SlotValue.FromText(name)), token);
                await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", name), entry, null, (true, null), token);
            }
        }
    }

    private sealed class PausedRangeReader : ICacheRawReader<StoredValue>
    {
        private readonly ICacheRawReader<StoredValue> _inner;
        private readonly TaskCompletionSource _entered;
        private readonly ManualResetEventSlim _resume;

        internal PausedRangeReader(ICacheRawReader<StoredValue> inner, TaskCompletionSource entered, ManualResetEventSlim resume)
        {
            _inner = inner;
            _entered = entered;
            _resume = resume;
        }

        public NodeCacheEntry<StoredValue>? GetEntryRaw(CacheKey key, CancellationToken cancellationToken)
        {
            if (key != new CacheKey("cache", "held"))
                throw new InvalidDataException("Export included a key outside the frozen tuple interval.");
            _ = _entered.TrySetResult();
            _resume.Wait(cancellationToken);
            return _inner.GetEntryRaw(key, cancellationToken);
        }
    }
}
