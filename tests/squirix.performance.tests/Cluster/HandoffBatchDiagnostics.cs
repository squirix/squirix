extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Text.Json.Nodes;
using Squirix.Transport;
using ClusterNativeRedirect = Sdk::Squirix.Networking.Scurry.ClusterNativeRedirect;
using Frames = Sdk::Squirix.Networking.Scurry.Frames;

namespace Squirix.PerformanceTests.Cluster;

/// <summary>Preserves all point outcomes in the failing assertion without issuing another read.</summary>
internal static class HandoffBatchDiagnostics
{
    internal static JsonObject Describe(IReadOnlyList<CacheBatchItemResult<CacheValueResult<long>>> results, bool afterExit, long started, long finished)
    {
        var items = new JsonArray();
        for (var index = 0; index < results.Count; index++)
        {
            var result = results[index];
            JsonNode item = new JsonObject
            {
                ["index"] = index,
                ["role"] = index == 1 ? "deleted" : "moving",
                ["succeeded"] = result.Succeeded,
                ["found"] = result.Succeeded ? result.Result.Found : null,
                ["failure"] = result.Error is { } error ? DescribeError(error) : null,
            };
            items.Add(item);
        }

        return new JsonObject
        {
            ["operation"] = "GetManyAsync",
            ["phase"] = afterExit ? "after-target-exit" : "before-join",
            ["start"] = started,
            ["end"] = finished,
            ["timestampFrequency"] = Stopwatch.Frequency,
            ["elapsedMs"] = Stopwatch.GetElapsedTime(started, finished).TotalMilliseconds,
            ["items"] = items,
        };
    }

    private static JsonObject DescribeError(Exception error)
    {
        var report = new JsonObject
        {
            ["type"] = error.GetType().Name,
            ["cause"] = error.GetBaseException().GetType().Name,
            ["stack"] = error.StackTrace,
        };
        if (error is not SquirixTransportException rpc)
            return report;

        report["status"] = Enum.GetName(rpc.StatusCode) ?? $"{rpc.StatusCode:D}";
        report["beforeSubmission"] = rpc.FailedBeforeSubmission;
        report["connectTimeout"] = rpc.ConnectAttemptTimedOut;
        report["detail"] = rpc.Status.Detail switch
        {
            ClusterNativeRedirect.Detail or ClusterNativeRedirect.RouteUnavailable or ClusterNativeRedirect.Retry or ClusterNativeRedirect.ReadQuorumUnconfirmed
                or ClusterNativeRedirect.ReadIndexUnapplied or ClusterNativeRedirect.ExpiryNotStarted or Frames.OwnerUnreachableDetail => rpc.Status.Detail,
            _ => null,
        };
        if (rpc.Status.Redirect is { } redirect)
        {
            report["group"] = redirect.Hint.GroupId;
            report["epoch"] = redirect.Hint.Epoch;
            report["term"] = redirect.Hint.Term;
            report["asking"] = redirect.Hint.Asking;
        }

        return report;
    }
}
