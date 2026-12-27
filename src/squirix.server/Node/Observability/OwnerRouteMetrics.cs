using System;
using System.Diagnostics.Metrics;
using Squirix.Server.Attributes;

namespace Squirix.Server.Node.Observability;

/// <summary>Counts actual direct requests and server forwarding attempts for point operations.</summary>
[Immutable]
internal sealed class OwnerRouteMetrics
{
    internal OwnerRouteMetrics(Meter? meter)
    {
        DirectRequests = meter?.CreateCounter<long>("squirix_native_direct_requests_total", "{request}", "Native point requests carrying direct cluster coordinates");
        DirectRefused = meter?.CreateCounter<long>("squirix_native_direct_refused_total", "{request}", "Explicit refusals of native direct point requests");
        DirectSucceeded = meter?.CreateCounter<long>("squirix_native_direct_succeeded_total", "{request}", "Native direct point requests completed locally");
        OwnerForwards = meter?.CreateCounter<long>("squirix_owner_forwards_total", "{forward}", "Logical point operations sent to another node");
        RespRequests = meter?.CreateCounter<long>("squirix_resp_cluster_requests_total", "{request}", "RESP point requests inspected by the cluster route");
        RespRedirects = meter?.CreateCounter<long>("squirix_resp_cluster_redirects_total", "{redirect}", "RESP MOVED or ASK responses");
        RespAskReplies = meter?.CreateCounter<long>("squirix_resp_cluster_ask_replies_total", "{reply}", "RESP ASK replies emitted at ingress");
        RespAskingRequests = meter?.CreateCounter<long>("squirix_resp_cluster_asking_requests_total", "{request}", "RESP ASKING commands received after connection authentication");
        RespAskReplies?.Add(0);
        RespAskingRequests?.Add(0);
        DirectRequests?.Add(0);
        DirectRefused?.Add(0);
        DirectSucceeded?.Add(0);
        RespRequests?.Add(0);
        RespRedirects?.Add(0);
        OwnerForwards?.Add(0);
    }

    internal Counter<long>? DirectRefused { get; }

    internal Counter<long>? DirectRequests { get; }

    internal Counter<long>? DirectSucceeded { get; }

    internal Counter<long>? OwnerForwards { get; }

    internal Counter<long>? RespAskReplies { get; }

    internal Counter<long>? RespAskingRequests { get; }

    internal Counter<long>? RespRedirects { get; }

    internal Counter<long>? RespRequests { get; }

    internal void ObserveRespReply(ReadOnlySpan<byte> reply)
    {
        if (reply.StartsWith("-ASK "u8))
            RespAskReplies?.Add(1);
        else if (!reply.StartsWith("-MOVED "u8))
            return;

        RespRedirects?.Add(1);
    }
}
