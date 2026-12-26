using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Checks that a reachable endpoint cannot serve or write through a specific stale route.</summary>
internal static class DynamicMinorityNativeProbe
{
    internal static Task VerifyAsync(Uri endpoint, (string Group, ulong Epoch, ulong Term) route, string cache, string[] keys, CancellationToken token) => VerifyAsync(
        endpoint,
        new ClusterDirectHint(route.Group, route.Epoch, route.Term),
        cache,
        keys,
        token);

    internal static async Task VerifyAsync(Uri endpoint, ClusterDirectHint hint, string cache, string[] keys, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        foreach (var key in keys)
            await VerifyKeyAsync(channel, hint, cache, key, token).ConfigureAwait(false);
    }

    internal static async Task<string[]> VerifyIsolatedAsync(Uri endpoint, string? credential, string cache, string key, CancellationToken token)
    {
        // A single socket endpoint, no SDK rerouting and no stale hint to reject in lieu of checking authority.
        using var channel = new PublicBinaryChannel(endpoint, credential);
        var client = new CacheWireClient(channel);
        var read = new GetValueAsyncRequest { CacheName = cache, Key = key };
        var write = Write(cache, key, "forbidden-minority-write");
        return
        [
            await VerifyRefusedAsync(client.GetValueAsync(read, cancellationToken: token), token).ConfigureAwait(false),
            await VerifyRefusedAsync(client.SetEntryAsync(write, cancellationToken: token), token).ConfigureAwait(false),
        ];
    }

    private static Task<T> SendAsync<T>(
        PublicBinaryChannel channel,
        in ClusterDirectHint hint,
        BinaryOperation operation,
        WireMessage request,
        WireParser<T> response,
        CancellationToken token)
        where T : WireMessage => channel.ExchangeAsync(
        BinaryOperation.ClusterCall,
        new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request },
        response,
        null,
        token);

    private static async Task VerifyKeyAsync(PublicBinaryChannel channel, ClusterDirectHint hint, string cache, string key, CancellationToken token)
    {
        var read = new GetValueAsyncRequest { CacheName = cache, Key = key };
        var write = Write(cache, key, "forbidden-minority-write");
        _ = await VerifyRefusedAsync(SendAsync(channel, in hint, BinaryOperation.GetValue, read, GetValueAsyncResponse.Parser, token), token);
        _ = await VerifyRefusedAsync(SendAsync(channel, in hint, BinaryOperation.SetEntry, write, SetAsyncResponse.Parser, token), token);
    }

    private static async Task<string> VerifyRefusedAsync(Task attempt, CancellationToken token)
    {
        try
        {
            await attempt.WaitAsync(TimeSpan.FromSeconds(12), TimeProvider.System, token);
        }
        catch (ServerCallException failure) when (PublicBinaryChannel.IsExplicitRefusal(failure))
        {
            return failure.StatusCode == FrameStatus.Unavailable ? nameof(FrameStatus.Unavailable) : nameof(FrameStatus.FailedPrecondition);
        }

        throw new InvalidOperationException("A fenced native endpoint served a request.");
    }

    private static SetEntryAsyncRequest Write(string cache, string key, string value) => new()
    {
        CacheName = cache,
        Key = key,
        OperationId = RpcOperationIdentity.New(),
        Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
    };

    /// <summary>Retains the key and stamp verified before leadership changed.</summary>
    internal sealed class VerifiedRoute
    {
        private readonly string _cache;
        private readonly (string Key, ClusterDirectHint Hint)[] _routes;

        private VerifiedRoute(string cache, (string Key, ClusterDirectHint Hint)[] routes)
        {
            _cache = cache;
            _routes = routes;
        }

        internal static async Task<VerifiedRoute> CaptureAsync(
            Uri leader,
            (string Group, ulong Epoch, ulong Term) placement,
            string cache,
            (string Key, string? Expected)[] probes,
            CancellationToken token)
        {
            ArgumentOutOfRangeException.ThrowIfZero(probes.Length);
            using var channel = new PublicBinaryChannel(leader);
            var client = new CacheWireClient(channel);
            var routes = new (string, ClusterDirectHint)[probes.Length];
            for (var i = 0; i < probes.Length; i++)
            {
                var (key, expected) = probes[i];
                var route = await DynamicTopologyProbe.ReadLeaderHintAsync(client, leader, (placement.Group, placement.Epoch), key, token).ConfigureAwait(false);
                if (route is not { Range: not null } hint || hint.Term != placement.Term)
                    throw new InvalidOperationException("The expected range leader was not serving before the fault.");

                var request = new GetValueAsyncRequest { CacheName = cache, Key = key };
                var read = await SendAsync(channel, in hint, BinaryOperation.GetValue, request, GetValueAsyncResponse.Parser, token).ConfigureAwait(false);
                if (read.Found != (expected != null) || !string.Equals(read.Value?.StringValue, expected, StringComparison.Ordinal))
                    throw new InvalidOperationException("The direct pre-fault read disagrees with the expected register.");
                if (expected != null)
                {
                    // The same wire operation must work under this leader before its refusal counts.
                    var write = Write(cache, key, expected);
                    _ = await SendAsync(channel, in hint, BinaryOperation.SetEntry, write, SetAsyncResponse.Parser, token).ConfigureAwait(false);
                }

                routes[i] = (key, hint);
            }

            return new VerifiedRoute(cache, routes);
        }

        internal async Task VerifyRefusalAsync(Uri endpoint, CancellationToken token)
        {
            using var channel = new PublicBinaryChannel(endpoint);
            foreach (var (key, hint) in _routes)
                await VerifyKeyAsync(channel, hint, _cache, key, token).ConfigureAwait(false);
        }
    }
}
