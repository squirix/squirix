using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Observability;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

public sealed partial class RespRangeIngressTests
{
    /// <summary>Only top-level redirects count, including an unexpected reply from a peer in a pipeline.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CountsOnlyFramedRedirectsAtIngress(CancellationToken token)
    {
        await using var host = await CreateHostAsync(null, token);
        using var meter = new Meter("Squirix.RespRangeIngressTests");
        var routes = new OwnerRouteMetrics(meter);
        long requests = 0;
        long redirects = 0;
        long asks = 0;
        long asking = 0;
        using var listener = new MeterListener();
        listener.SetMeasurementEventCallback<long>((instrument, count, _, _) =>
        {
            switch (instrument.Name)
            {
                case "squirix_resp_cluster_requests_total":
                    requests += count;
                    break;
                case "squirix_resp_cluster_redirects_total":
                    redirects += count;
                    break;
                case "squirix_resp_cluster_ask_replies_total":
                    asks += count;
                    break;
                case "squirix_resp_cluster_asking_requests_total":
                    asking += count;
                    break;
                default:
                    return;
            }
        });
        listener.InstrumentPublished = (instrument, target) =>
        {
            if (instrument.Meter == meter)
                target.EnableMeasurementEvents(instrument);
        };
        listener.Start();

        var peer = new Peer { RejectNextRoute = true };
        var get = RespTestHost.Command("GET", Key);
        peer.Replies.Enqueue("$7\r\n-MOVED \r\n");
        peer.Replies.Enqueue("$5\r\n-ASK \r\n");
        var actual = await RunAsync(host, peer, get + get + get, token, routes: routes);
        _ = await Assert.That(actual).IsEqualTo(Retry + "$7\r\n-MOVED \r\n$5\r\n-ASK \r\n");
        _ = await Assert.That((requests, redirects, asks, asking)).IsEqualTo((3L, 0L, 0L, 0L));

        // Inject legacy error frames to prove zeroes above cannot come from unwired counters.
        const string moved = "-MOVED 42 localhost:6379\r\n";
        const string ask = "-ASK 42 localhost:6379\r\n";
        peer.Replies.Enqueue(moved);
        peer.Replies.Enqueue(ask);
        actual = await RunAsync(host, peer, get + RespTestHost.Command("aSkInG") + get, token, routes: routes);
        _ = await Assert.That(actual).IsEqualTo(moved + "-ERR Redis Cluster discovery is unavailable for range routing\r\n" + ask);
        _ = await Assert.That((requests, redirects, asks, asking)).IsEqualTo((5L, 2L, 1L, 1L));
    }
}
