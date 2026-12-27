using System;
using System.Diagnostics;
using TUnit.Core;

namespace Squirix.PerformanceTests.Cluster;

/// <summary>Captures only the attempts belonging to a single native probe.</summary>
internal static class NativeRouteTrace
{
    internal static ActivityListener Listen(Activity parent, Action<Activity>? observe = null)
    {
        var output = TestContext.GetRequiredCurrent().Output;
        _ = parent.SetIdFormat(ActivityIdFormat.W3C).Start();
        var listener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, "Squirix.Client", StringComparison.Ordinal),
            Sample = (ref ActivityCreationOptions<ActivityContext> options) =>
                options.Parent.SpanId == parent.SpanId && string.Equals(options.Name, "client.native.attempt", StringComparison.Ordinal)
                    ? ActivitySamplingResult.AllDataAndRecorded
                    : ActivitySamplingResult.None,
            ActivityStopped = span =>
            {
                if (span.ParentSpanId != parent.SpanId || !string.Equals(span.OperationName, "client.native.attempt", StringComparison.Ordinal))
                    return;

                observe?.Invoke(span);
                output.WriteLine(
                    $"native {parent.DisplayName} attempt={span.GetTagItem("attempt")} peer={span.GetTagItem("peer")} group={span.GetTagItem("group")} " +
                    $"term={span.GetTagItem("term")} epoch={span.GetTagItem("epoch")} redirected={span.GetTagItem("redirected")} " +
                    $"status={span.Status} reason={span.StatusDescription} beforeSubmission={span.GetTagItem("before_submission")} elapsedMs={span.Duration.TotalMilliseconds:F1}");
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }
}
