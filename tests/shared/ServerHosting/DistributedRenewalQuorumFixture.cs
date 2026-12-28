using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;

namespace Squirix.Testing.ServerHosting;

/// <summary>Exercises distributed renewal when the owner cannot confirm a majority.</summary>
public abstract class DistributedRenewalQuorumFixture : NodeIntegrationTestBase
{
    private protected const string CacheName = "renewal-quorum";

    private protected const string OwnerId = "node-a";

    private protected static Task<SetAsyncResponse> SeedAsync(CacheWireClient client, string key, CancellationToken cancellationToken)
    {
        var set = new SetDistributedAsyncRequest
        {
            CacheName = CacheName,
            Key = key,
            Value = new byte[] { 0, 255 },
            SlidingTicks = TimeSpan.FromMinutes(2).Ticks,
            OperationId = Guid.NewGuid().ToString("N"),
        };
        return client.SetDistributedAsync(set, cancellationToken: cancellationToken);
    }

    private protected sealed class ShiftableClock : TimeProvider
    {
        private long _offset;

        public override DateTimeOffset GetUtcNow() => System.GetUtcNow().AddTicks(Interlocked.Read(ref _offset));

        internal void Advance(TimeSpan amount) => _ = Interlocked.Add(ref _offset, amount.Ticks);
    }
}
