using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>Writes and verifies more active state than fits in a closed group snapshot.</summary>
/// <param name="Tag">Shared routing tag of the seeded entries.</param>
/// <param name="Expiry">Absolute expiration of every seeded entry.</param>
/// <param name="OperationId">Conditional-create outcome verified on the receiver.</param>
/// <param name="OutcomeStart">The monotonic timestamp just before the conditional request.</param>
/// <param name="OutcomeAck">The monotonic timestamp just after its acknowledgement.</param>
internal sealed record LargeReplicaImage(string Tag, DateTime Expiry, string OperationId, long OutcomeStart, long OutcomeAck)
{
    private const string Cache = "large-snapshot";
    private const string Markers = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!?.-";
    private const int Payload = 1024 * 1024;

    private GroupIdempotencyRecord? Original { get; init; }

    private RangeRoute? Range { get; init; }

    private (TimeSpan Age, long Started)? Restart { get; init; }

    private ulong Through { get; init; }

    internal static Task<LargeReplicaImage> StoreAsync(CacheWireClient client, string tag, CancellationToken token, RangeRoute? range = null) => StoreAsync(
        (request, stopping) => client.AddEntryIfAbsentAsync(request, cancellationToken: stopping),
        tag,
        token,
        range);

    internal static async Task<LargeReplicaImage> StoreAsync(
        Func<TryAddEntryAsyncRequest, CancellationToken, Task<TryAddAsyncResponse>> add,
        string tag,
        CancellationToken token,
        RangeRoute? range = null)
    {
        var expiry = DateTimeOffset.FromUnixTimeMilliseconds(TimeProvider.System.GetUtcNow().AddMinutes(20).ToUnixTimeMilliseconds()).UtcDateTime;
        var remembered = RpcOperationIdentity.New();
        long outcomeStarted = 0;
        long outcomeAcknowledged = 0;
        for (var index = 0; index < Markers.Length; index++)
        {
            var request = new TryAddEntryAsyncRequest
            {
                CacheName = Cache,
                Key = Key(tag, index, range),
                OperationId = index == Markers.Length - 1 ? remembered : RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = new string(Markers[index], Payload) }, ExpiresUtc = expiry },
            };
            if (index == Markers.Length - 1)
                outcomeStarted = TimeProvider.System.GetTimestamp();

            _ = await Assert.That((await add(request, token)).Added).IsTrue();
            if (index == Markers.Length - 1)
                outcomeAcknowledged = TimeProvider.System.GetTimestamp();
        }

        return new LargeReplicaImage(tag, expiry, remembered, outcomeStarted, outcomeAcknowledged) { Range = range };
    }

    internal ulong? AppliedReceiptIndex(ReplicaGroupApplier applier) =>
        applier.RangePrefix?.Image is { } image && Range is { } range && image.Group == range.Owner && image.Owned.AsSpan().Contains(range) ? Receipt(image)?.LogIndex : null;

    internal async Task<LargeReplicaImage> CaptureOutcomeAsync(ReplicaGroupApplier applier, ulong through, CancellationToken token)
    {
        var image = await AppliedImageAsync(applier, through, token);
        var original = Receipt(image) ?? ThrowHelper.Throw<GroupIdempotencyRecord>(new InvalidOperationException("The leader lost the acknowledged conditional create."));

        // An unrelated entry may have been applied after the leader captured the snapshot.
        // The snapshot must include the acknowledged operation and the original compaction boundary.
        return this with { Original = original, Through = Math.Max(through, original.LogIndex) };
    }

    internal async Task<LargeReplicaImage> ForRestartAsync(string directory, string group, CancellationToken token, Guid? cluster = null)
    {
        var published = await Assert.That(await new GroupSnapshotStore(directory, group, rangeCluster: cluster).ReadPublishedAsync(token)).IsNotNull();
        if (Range != null)
        {
            var baseline = RangeGroupImage.ReadBaseline(published.RangeImage);
            await VerifyRangeOutcomeAsync(baseline, null, token);
            return this with { Through = baseline.Applied.Index };
        }

        var age = OutcomeAge(published.CommittedOutcomes, published.CapturedUtc);
        _ = await Assert.That(age).IsNotNull().Because("the published snapshot must carry the acknowledged create");
        _ = await Assert.That(age.GetValueOrDefault()).IsGreaterThanOrEqualTo(TimeSpan.Zero);
        return this with { Restart = (age.GetValueOrDefault(), TimeProvider.System.GetTimestamp()) };
    }

    internal LargeReplicaImage Transferred(in RangeRoute successor, ulong publication)
    {
        // A published target has its own WAL positions. The imported receipt retains the original position.
        return Range is not { } parent || successor.Start != parent.Start || successor.End != parent.End ||
            successor.Owner == parent.Owner || successor.Epoch != parent.Epoch + 1 || Original == null || publication == 0
                ? throw new InvalidOperationException("A transferred image needs an exact successor and the original creation receipt.")
                : this with { Range = successor, Through = publication };
    }

    internal async Task VerifyAsync(ServerApplication blank, string group, CancellationToken token)
    {
        var registry = blank.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
        if (Range != null)
        {
            var applier = blank.Services.Require<ReplicaGroupAppliers>().For(group);
            var status = await log!.GetStatusAsync(token);
            var image = await AppliedImageAsync(applier, Math.Max(Through, status.LastAppliedIndex), token);
            await VerifyRangeOutcomeAsync(image, log, token);
        }
        else
        {
            await VerifyOutcomeAsync(log!.Idempotency);
        }

        long bytesRestored = 0;
        var cache = blank.Services.Require<OwnerCache>().Value;
        for (var index = 0; index < Markers.Length; index++)
        {
            var key = Key(Tag, index, Range);
            var entry = await cache.GetEntryAsync(new CacheKey(Cache, key), token);
            _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(Expiry).Because(key);
            var bytes = ThrowHelper.Required(entry, "Missing restored entry.").Value.Bytes;
            bytesRestored += bytes.Length;
            _ = await Assert.That(bytes.Length).IsEqualTo(Payload).Because(key);
            _ = await Assert.That(bytes.AsSpan().IndexOfAnyExcept(byte.CreateChecked(Markers[index]))).IsEqualTo(-1).Because(key);
        }

        _ = await Assert.That(bytesRestored).IsGreaterThan(GroupSnapshotStore.DefaultMaxSnapshotBytes);
    }

    private static string Key(string tag, int index, RangeRoute? range)
    {
        var prefix = string.Create(CultureInfo.InvariantCulture, $"large-{index:D2}{tag}");
        return range is { } route ? CatalogTestHost.KeyInRange(in route, prefix) : prefix;
    }

    private async Task<RangeGroupImage> AppliedImageAsync(ReplicaGroupApplier applier, ulong through, CancellationToken token)
    {
        // Completing a state install precedes ResetTo and publication of the recovered prefix.
        // Retain the immutable image observed by the predicate instead of reading the applier again.
        RangeGroupImage? applied = null;
        await applier.WaitUntilAsync(
            current =>
            {
                applied = current.RangePrefix?.Image;
                return applied != null && applied.Applied.Index >= through && Range is { } range && applied.Group == range.Owner && applied.Owned.AsSpan().Contains(range);
            },
            token);
        return applied!;
    }

    private async Task<bool> HasCommittedCollectionAsync(IFollowerLog log, RangeGroupImage image, GroupIdempotencyRecord original, CancellationToken token)
    {
        var issued = RangeRejectionFloor.IssuedAt(original.OperationId);
        var hash = RangePartitioner.HashUtf8(original.RoutingKey.Span);
        if (issued < 0 || original.ResolvedUtc is not { } resolved || Range is not { } range || image.Group != range.Owner || !image.Owned.AsSpan().Contains(range))
            return false;

        var covered = false;
        foreach (var floor in image.Floors)
        {
            if (floor.Start >= range.Start && floor.End <= range.End && floor.Start <= hash && floor.End > hash && floor.Issued >= issued)
            {
                covered = true;
                break;
            }
        }

        if (!covered)
            return false;

        // Only a replicated cutoff can authorize collection. Elapsed test time proves nothing on replay.
        var minimum = Math.Max(Math.Max(original.CreatedUtc.Ticks, resolved.Ticks), DateTimeOffset.FromUnixTimeMilliseconds(issued).UtcTicks);
        var status = await log.GetStatusAsync(token);
        for (var index = Through + 1; index <= image.Applied.Index && index <= status.CommitIndex; index++)
        {
            var read = await log.ReadEntriesAsync(index, 1, token);
            if (read.Entries.Count == 0 || !RangeRetryRecord.HasMarker(read.Entries[0].PayloadSpan))
                continue;

            var item = RangeRetryRecord.Decode(read.Entries[0].PayloadSpan);
            if (item.Cluster == image.Cluster && item.Group == image.Group && item.PreviousBatch == Guid.Empty && item.Position.Index == index &&
                item.Position.Term == read.Entries[0].Term && item.CutoffUtcTicks >= minimum)
                return true;
        }

        return false;
    }

    private TimeSpan? OutcomeAge(IReadOnlyList<GroupIdempotencyRecord> records, DateTime capturedUtc)
    {
        foreach (var outcome in records)
        {
            if (string.Equals(outcome.OperationId, OperationId, StringComparison.Ordinal))
                return capturedUtc - outcome.ResolvedUtc;
        }

        return null;
    }

    private GroupIdempotencyRecord? Receipt(RangeGroupImage image)
    {
        foreach (var receipt in image.Receipts)
        {
            if (string.Equals(receipt.OperationId, OperationId, StringComparison.Ordinal))
                return receipt;
        }

        return null;
    }

    private async Task VerifyOutcomeAsync(GroupIdempotencyState outcomes)
    {
        var records = outcomes.ExportResolved(out var capturedUtc);
        var actual = OutcomeAge(records, capturedUtc);
        if (Restart is { } restart)
        {
            // Recovery anchors the age frozen at capture. Export rounds the resulting age up to a millisecond.
            var upper = restart.Age + TimeProvider.System.GetElapsedTime(restart.Started) + TimeSpan.FromMilliseconds(1);
            if (upper < outcomes.Retention)
                _ = await Assert.That(actual).IsNotNull().Because("the remaining snapshot replay window has not elapsed");

            if (actual is { } age)
            {
                _ = await Assert.That(age).IsGreaterThanOrEqualTo(restart.Age);
                _ = await Assert.That(age).IsLessThanOrEqualTo(upper);
                _ = await Assert.That(age).IsLessThanOrEqualTo(outcomes.Retention);
            }

            return;
        }

        var skew = PolicyOptions.RfIdempotencyClockSkewAllowance;
        if (TimeProvider.System.GetElapsedTime(OutcomeStart) < outcomes.Retention - skew)
            _ = await Assert.That(actual).IsNotNull().Because("the operation remains within its replay window");
        else if (TimeProvider.System.GetElapsedTime(OutcomeAck) > outcomes.Retention + skew)
            _ = await Assert.That(actual).IsNull().Because("handoff preserves the age of the original outcome");
    }

    private async Task VerifyRangeOutcomeAsync(RangeGroupImage image, IFollowerLog? log, CancellationToken token)
    {
        var original = Original!.Value;
        _ = await Assert.That(image.Applied.Index).IsGreaterThanOrEqualTo(Through);
        _ = await Assert.That(image.Group).IsEqualTo(Range!.Value.Owner);
        _ = await Assert.That(image.Owned.AsSpan().Contains(Range.Value)).IsTrue();
        if (Receipt(image) is not { } actual)
        {
            if (log == null || image.Applied.Index == Through || !await HasCommittedCollectionAsync(log, image, original, token))
                throw new InvalidOperationException("The range lost the acknowledged create without a committed collection and rejection floor.");

            return;
        }

        _ = await Assert.That(original.ResolvedUtc).IsNotNull();
        _ = await Assert.That((actual.Kind, actual.CreatedUtc)).IsEqualTo((original.Kind, original.CreatedUtc));
        _ = await Assert.That((actual.OperationScope, actual.ResolvedUtc, actual.LogIndex, actual.Term))
                        .IsEqualTo((original.OperationScope, original.ResolvedUtc, original.LogIndex, original.Term));
        _ = await Assert.That(actual.OutcomePayload.Span.SequenceEqual(original.OutcomePayload.Span)).IsTrue();
        _ = await Assert.That(actual.OperationFingerprint.Span.SequenceEqual(original.OperationFingerprint.Span)).IsTrue();
        _ = await Assert.That(actual.RoutingKey.Span.SequenceEqual(original.RoutingKey.Span)).IsTrue();
    }
}
