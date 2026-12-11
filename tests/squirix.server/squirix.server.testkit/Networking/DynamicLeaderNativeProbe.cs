using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Confirms a published leader serves a string through its exact Native route.</summary>
internal static class DynamicLeaderNativeProbe
{
    internal static async Task<(ulong Term, bool Found, string? Value)> ReadFromLeaderAsync(
        Uri endpoint, (string Group, ulong Epoch) placement, string cacheName, string key, CancellationToken token)
    {
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(25), TimeProvider.System, token);
        using var channel = new PublicBinaryChannel(endpoint);
        var read = new GetValueAsyncRequest { CacheName = cacheName, Key = key };

        while (true)
        {
            var (leader, term) = await DynamicTopologyProbe.FindLeaderAsync(endpoint, key, placement.Epoch, null, deadline.Token).ConfigureAwait(false);
            if (leader == endpoint)
            {
                var request = new ClusterDirectCall
                {
                    Operation = BinaryOperation.GetValue,
                    Hint = new ClusterDirectHint(placement.Group, placement.Epoch, term),
                    PayloadMessage = read,
                };
                try
                {
                    var value = await channel.ExchangeAsync(BinaryOperation.ClusterCall, request, GetValueAsyncResponse.Parser, null, deadline.Token).ConfigureAwait(false);
                    return (term, value.Found, value.Value?.StringValue);
                }
                catch (ServerCallException error) when (
                    (error.StatusCode == FrameStatus.Unavailable && string.Equals(error.Message, ClusterNativeRedirect.RouteUnavailable, StringComparison.Ordinal)) ||
                    (error.StatusCode == FrameStatus.FailedPrecondition && string.Equals(error.Message, ClusterNativeRedirect.Detail, StringComparison.Ordinal)))
                {
                    // The observed route changed before the read reached the leader.
                }
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }
}
