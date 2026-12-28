using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Errors;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

internal static class CatalogSourceAssertions
{
    internal static async Task VerifyRefusedAsync(CacheWireClient client, string key, CancellationToken token, UpdateAsyncRequest? compare = null)
    {
        var read = client.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
        var readError = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(read, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        if (compare != null)
        {
            var conditional = client.UpdateAsync(compare, cancellationToken: token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(conditional, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(readError.StatusCode);
        }

        var write = client.SetEntryAsync(CreateWrite(key), cancellationToken: token);
        var writeError = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(write, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((readError.StatusCode, readError.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
        _ = await Assert.That((writeError.StatusCode, writeError.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
    }
}
