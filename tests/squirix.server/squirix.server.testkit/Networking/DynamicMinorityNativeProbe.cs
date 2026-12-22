using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Checks that a reachable endpoint cannot serve or write through a specific stale route.</summary>
internal static class DynamicMinorityNativeProbe
{
    internal static Task VerifyAsync(Uri endpoint, (string Group, ulong Epoch, ulong Term) route, string cache, string[] keys, CancellationToken token) =>
        VerifyAsync(endpoint, new ClusterDirectHint(route.Group, route.Epoch, route.Term), cache, keys, token);

    internal static async Task VerifyAsync(Uri endpoint, ClusterDirectHint hint, string cache, string[] keys, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        foreach (var key in keys)
        {
            var read = new GetValueAsyncRequest { CacheName = cache, Key = key };
            var write = new SetEntryAsyncRequest
            {
                CacheName = cache,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "forbidden-minority-write" } },
            };
            await VerifyRefusedAsync(SendAsync(channel, in hint, BinaryOperation.GetValue, read, GetValueAsyncResponse.Parser, token), token);
            await VerifyRefusedAsync(SendAsync(channel, in hint, BinaryOperation.SetEntry, write, SetAsyncResponse.Parser, token), token);
        }
    }

    private static Task<T> SendAsync<T>(
        PublicBinaryChannel channel, in ClusterDirectHint hint, BinaryOperation operation, WireMessage request, WireParser<T> response, CancellationToken token)
        where T : WireMessage =>
        channel.ExchangeAsync(BinaryOperation.ClusterCall, new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request }, response, null, token);

    private static async Task VerifyRefusedAsync(Task attempt, CancellationToken token)
    {
        try
        {
            await attempt.WaitAsync(TimeSpan.FromSeconds(12), TimeProvider.System, token);
        }
        catch (ServerCallException failure) when (failure.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
        {
            return;
        }

        throw new InvalidOperationException("The stale native route served a request.");
    }
}
