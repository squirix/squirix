using System;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using Squirix.Networking.Scurry;
using Squirix.Transport;

namespace Squirix.Internal.Cluster.Observability;

/// <summary>Counts additional point sends and traces routing coordinates only when requested.</summary>
internal static class NativeAttemptDiagnostics
{
    private static readonly Counter<long> Redirects = MeterRegistry.Meter.CreateCounter<long>("squirix_native_sdk_redirects_total");
    private static readonly Counter<long> Retries = MeterRegistry.Meter.CreateCounter<long>("squirix_native_sdk_retries_total");
    private static readonly ActivitySource Source = new("Squirix.Client", "1.0.0");

    internal static bool Observe(int attempt, bool redirected)
    {
        if (redirected)
            Redirects.Add(1);
        else if (attempt > 1)
            Retries.Add(1);

        return Source.HasListeners();
    }

    internal static Activity? Start(in ClusterDirectHint hint, string peer, int attempt, bool redirected)
    {
        var activity = Source.StartActivity("client.native.attempt", ActivityKind.Client);
        if (activity == null)
            return null;

        _ = activity.SetTag("group", hint.GroupId);
        _ = activity.SetTag("term", hint.Term.ToString(CultureInfo.InvariantCulture));
        _ = activity.SetTag("epoch", hint.Epoch.ToString(CultureInfo.InvariantCulture));
        _ = activity.SetTag("peer", peer);
        _ = activity.SetTag("attempt", attempt.ToString(CultureInfo.InvariantCulture));
        _ = activity.SetTag("redirected", redirected ? "true" : "false");
        return activity;
    }

    internal static void RecordFailure(Activity? activity, SquirixTransportException error)
    {
        if (activity == null)
            return;

        var detail = error.Status.Detail;
        var status = Enum.GetName(error.StatusCode) ?? "Unknown";
        _ = activity.SetTag("status", status);
        _ = activity.SetTag("before_submission", error.FailedBeforeSubmission ? "true" : "false");
        _ = activity.SetStatus(ActivityStatusCode.Error, ClusterNativeRedirect.IsKnownRefusal(detail) ? detail : status);
    }
}
