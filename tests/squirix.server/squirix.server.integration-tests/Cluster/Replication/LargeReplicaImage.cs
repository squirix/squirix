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
internal sealed record LargeReplicaImage(string Tag, DateTime Expiry, string OperationId)
{
    private const string Cache = "large-snapshot";
    private const string Markers = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!?.-";
    private const int Payload = 1024 * 1024;

    internal static async Task<LargeReplicaImage> StoreAsync(CacheWireClient client, string tag, CancellationToken token)
    {
        var expiry = DateTimeOffset.FromUnixTimeMilliseconds(TimeProvider.System.GetUtcNow().AddMinutes(20).ToUnixTimeMilliseconds()).UtcDateTime;
        var remembered = RpcOperationIdentity.New();
        for (var index = 0; index < Markers.Length; index++)
        {
            var request = new TryAddEntryAsyncRequest
            {
                CacheName = Cache,
                Key = Key(tag, index),
                OperationId = index == 0 ? remembered : RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = new string(Markers[index], Payload) }, ExpiresUtc = expiry },
            };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
        }

        return new LargeReplicaImage(tag, expiry, remembered);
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

        _ = await Assert.That(retained).IsTrue();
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
