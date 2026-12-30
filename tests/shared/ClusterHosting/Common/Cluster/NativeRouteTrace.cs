using System;
using System.Diagnostics;
using Squirix.Server.TestKit.Diagnostics;
using TUnit.Core;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Captures only the attempts belonging to a single native probe.</summary>
internal static class NativeRouteTrace
{
    internal static ActivityListener Listen(Activity parent, Action<Activity>? observe = null)
    {
        var trace = FailureTrace<Attempt>.For(TestContext.GetRequiredCurrent(), static item => item.Describe());
        _ = parent.SetIdFormat(ActivityIdFormat.W3C).Start();
        var listener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, "Squirix.Client", StringComparison.Ordinal),
            Sample = (ref options) => options.Parent.SpanId == parent.SpanId && string.Equals(options.Name, "client.native.attempt", StringComparison.Ordinal)
                ? ActivitySamplingResult.AllDataAndRecorded
                : ActivitySamplingResult.None,
            ActivityStopped = span =>
            {
                if (span.ParentSpanId != parent.SpanId || !string.Equals(span.OperationName, "client.native.attempt", StringComparison.Ordinal))
                    return;

                observe?.Invoke(span);
                trace.Record(new Attempt(parent.DisplayName, span));
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private readonly record struct Attempt(string Operation, Activity Span)
    {
        internal string Describe() =>
            $"native {Operation} attempt={Span.GetTagItem("attempt")} peer={Span.GetTagItem("peer")} group={Span.GetTagItem("group")} " +
            $"term={Span.GetTagItem("term")} epoch={Span.GetTagItem("epoch")} redirected={Span.GetTagItem("redirected")} " +
            $"status={Span.Status} reason={Span.StatusDescription} beforeSubmission={Span.GetTagItem("before_submission")} elapsedMs={Span.Duration.TotalMilliseconds:F1}";
    }
}
