using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;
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

    internal static async Task<LargeReplicaImage> StoreAsync(CacheWireClient client, string tag, CancellationToken token)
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

            _ = await Assert.That((await client.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            if (index == Markers.Length - 1)
                outcomeAcknowledged = TimeProvider.System.GetTimestamp();
        }

        return new LargeReplicaImage(tag, expiry, remembered, outcomeStarted, outcomeAcknowledged);
    }

    internal async Task VerifyAsync(ServerApplication blank, string group, CancellationToken token)
    {
        var registry = blank.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
        var retained = false;
        foreach (var outcome in log!.Idempotency.ExportResolved(out _))
        {
            if (!string.Equals(outcome.OperationId, OperationId, StringComparison.Ordinal))
                continue;

            retained = outcome.IsResolved;
            break;
        }

        var latestAge = TimeProvider.System.GetElapsedTime(OutcomeStart);
        var earliestAge = TimeProvider.System.GetElapsedTime(OutcomeAck);
        var skew = PolicyOptions.RfIdempotencyClockSkewAllowance;
        if (latestAge < log.Idempotency.Retention - skew)
            _ = await Assert.That(retained).IsTrue().Because("the operation remains within its replay window");
        else if (earliestAge > log.Idempotency.Retention + skew)
            _ = await Assert.That(retained).IsFalse().Because("handoff and recovery preserve the age of the original outcome");
        long bytesRestored = 0;
        var cache = blank.Services.Require<OwnerLocalCache>().Value;
        for (var index = 0; index < Markers.Length; index++)
        {
            var key = Key(Tag, index);
            var entry = await cache.GetEntryAsync(Cache, key, token);
            _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(Expiry).Because(key);
            var bytes = entry!.Value.Bytes;
            bytesRestored += bytes.Length;
            _ = await Assert.That(bytes.Length).IsEqualTo(Payload).Because(key);
            _ = await Assert.That(bytes.AsSpan().IndexOfAnyExcept(byte.CreateChecked(Markers[index]))).IsEqualTo(-1).Because(key);
        }

        _ = await Assert.That(bytesRestored).IsGreaterThan(GroupSnapshotStore.DefaultMaxSnapshotBytes);
    }

    private static string Key(string tag, int index) => string.Create(CultureInfo.InvariantCulture, $"large-{index:D2}{tag}");
}
