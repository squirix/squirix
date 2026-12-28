using System;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks that a missing entry, a failed read and a duplicate position remain distinguishable.</summary>
[Property("Suite", "Smoke")]
public sealed class HandoffBatchDiagnosticsTests
{
    /// <summary>Each position retains its original outcome, even when only one copy of a key fails.</summary>
    [Test]
    public async Task DuplicateReadKeepsItsOwnFailure()
    {
        var timeout = new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DeadlineExceeded, "private detail", new TimeoutException()))
        {
            ConnectAttemptTimedOut = true,
        };
        var report = HandoffBatchDiagnostics.Describe(
            [
                new CacheBatchItemResult<CacheValueResult<long>>(new CacheValueResult<long>(true, 12), null),
                new CacheBatchItemResult<CacheValueResult<long>>(new CacheValueResult<long>(false, 0), null), new CacheBatchItemResult<CacheValueResult<long>>(default, timeout),
            ],
            true,
            1,
            2);
        var items = report["items"]!.AsArray();
        _ = await Assert.That(report["phase"]!.GetValue<string>()).IsEqualTo("after-target-exit");
        _ = await Assert.That(items.Count).IsEqualTo(3);
        _ = await Assert.That(items[0]!["found"]!.GetValue<bool>()).IsTrue();
        _ = await Assert.That(items[1]!["found"]!.GetValue<bool>()).IsFalse();
        _ = await Assert.That(items[2]!["found"]).IsNull();
        var failure = items[2]!["failure"]!;
        _ = await Assert.That(failure["status"]!.GetValue<string>()).IsEqualTo("DeadlineExceeded");
        _ = await Assert.That(failure["connectTimeout"]!.GetValue<bool>()).IsTrue();
        _ = await Assert.That(failure["cause"]!.GetValue<string>()).IsEqualTo(nameof(TimeoutException));
        _ = await Assert.That(report.ToJsonString()).DoesNotContain("private detail");
    }

    /// <summary>A pre-submission route refusal remains visible without another topology request.</summary>
    [Test]
    public async Task ReportsRouteRefusal()
    {
        var refusal = new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.RouteUnavailable))
        {
            FailedBeforeSubmission = true,
        };
        var report = HandoffBatchDiagnostics.Describe(
            [
                new CacheBatchItemResult<CacheValueResult<long>>(default, refusal), new CacheBatchItemResult<CacheValueResult<long>>(new CacheValueResult<long>(true, 11), null),
                new CacheBatchItemResult<CacheValueResult<long>>(new CacheValueResult<long>(true, 10), null),
            ],
            false,
            1,
            2);
        var failure = report["items"]![0]!["failure"]!;
        _ = await Assert.That(report["phase"]!.GetValue<string>()).IsEqualTo("before-join");
        _ = await Assert.That(failure["detail"]!.GetValue<string>()).IsEqualTo(ClusterNativeRedirect.RouteUnavailable);
        _ = await Assert.That(failure["beforeSubmission"]!.GetValue<bool>()).IsTrue();
    }
}
