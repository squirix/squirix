using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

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

    private (TimeSpan Age, long Started)? Restart { get; init; }

    internal static Task<LargeReplicaImage> StoreAsync(CacheWireClient client, string tag, CancellationToken token) =>
        StoreAsync((request, stopping) => client.AddEntryIfAbsentAsync(request, cancellationToken: stopping), tag, token);

    internal static async Task<LargeReplicaImage> StoreAsync(
        Func<TryAddEntryAsyncRequest, CancellationToken, Task<TryAddAsyncResponse>> add, string tag, CancellationToken token)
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
                Key = Key(tag, index),
                OperationId = index == Markers.Length - 1 ? remembered : RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = new string(Markers[index], Payload) }, ExpiresUtc = expiry },
            };
            if (index == Markers.Length - 1)
                outcomeStarted = TimeProvider.System.GetTimestamp();

            _ = await Assert.That((await add(request, token)).Added).IsTrue();
            if (index == Markers.Length - 1)
                outcomeAcknowledged = TimeProvider.System.GetTimestamp();
        }

        return new LargeReplicaImage(tag, expiry, remembered, outcomeStarted, outcomeAcknowledged);
    }

    internal async Task<LargeReplicaImage> ForRestartAsync(string directory, string group, CancellationToken token)
    {
        var snapshot = await new GroupSnapshotStore(directory, group).ReadPublishedAsync(token);
        _ = await Assert.That(snapshot).IsNotNull();
        var published = snapshot.GetValueOrDefault();
        var age = OutcomeAge(published.CommittedOutcomes, published.CapturedUtc);
        _ = await Assert.That(age).IsNotNull().Because("the published snapshot must carry the acknowledged create");
        _ = await Assert.That(age.GetValueOrDefault()).IsGreaterThanOrEqualTo(TimeSpan.Zero);
        return this with { Restart = (age.GetValueOrDefault(), TimeProvider.System.GetTimestamp()) };
    }

    internal async Task VerifyAsync(ServerApplication blank, string group, CancellationToken token)
    {
        var registry = blank.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
        await VerifyOutcomeAsync(log!.Idempotency);
        long bytesRestored = 0;
        var cache = blank.Services.Require<OwnerCache>().Value;
        for (var index = 0; index < Markers.Length; index++)
        {
            var key = Key(Tag, index);
            var entry = await cache.GetEntryAsync(new CacheKey(Cache, key), token);
            _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(Expiry).Because(key);
            var bytes = ThrowHelper.Required(entry, "Missing restored entry.").Value.Bytes;
            bytesRestored += bytes.Length;
            _ = await Assert.That(bytes.Length).IsEqualTo(Payload).Because(key);
            _ = await Assert.That(bytes.AsSpan().IndexOfAnyExcept(byte.CreateChecked(Markers[index]))).IsEqualTo(-1).Because(key);
        }

        _ = await Assert.That(bytesRestored).IsGreaterThan(GroupSnapshotStore.DefaultMaxSnapshotBytes);
    }

    private static string Key(string tag, int index) => string.Create(CultureInfo.InvariantCulture, $"large-{index:D2}{tag}");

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

    private TimeSpan? OutcomeAge(IReadOnlyList<GroupIdempotencyRecord> records, DateTime capturedUtc)
    {
        foreach (var outcome in records)
        {
            if (string.Equals(outcome.OperationId, OperationId, StringComparison.Ordinal))
                return capturedUtc - outcome.ResolvedUtc;
        }

        return null;
    }
}
