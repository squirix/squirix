using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Verifies clear outcomes when one serving group has an ambiguous removal.</summary>
public sealed class RemoteClearGroupTests
{
    /// <summary>The failing group keeps its acknowledged count and leaves later keys unsent. The other group completes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task AmbiguousRemovalPreservesPartialOutcome(CancellationToken token)
    {
        var error = new CommitOutcomeUnknownException("The deletion may have committed.");
        var attempted = new List<string>();
        var failing = RemoteClearGroup.RunAsync(
            "group-a",
            (Attempts: attempted, Error: error),
            static (_, _, _) => ValueTask.FromResult(new ClusterScanResponse { Keys = { "a-first", "a-unknown", "a-next" } }),
            static (state, key, _) =>
            {
                state.Attempts.Add(key);
                return string.Equals(key, "a-unknown", StringComparison.Ordinal) ? ValueTask.FromException<bool>(state.Error) : ValueTask.FromResult(true);
            },
            token);
        var healthy = RemoteClearGroup.RunAsync(
            "group-b",
            true,
            static (_, after, _) => ValueTask.FromResult(after.Length == 0
                ? new ClusterScanResponse { More = true, AfterKey = "b-first", Keys = { "b-first" } }
                : new ClusterScanResponse { Keys = { "b-last" } }),
            static (removed, _, _) => ValueTask.FromResult(removed),
            token);

        var results = await Task.WhenAll(failing, healthy);
        _ = await Assert.That(results[0].GroupId).IsEqualTo("group-a");
        _ = await Assert.That(results[0].RemovedCount).IsEqualTo(1L);
        _ = await Assert.That(results[0].Error).IsSameReferenceAs(error);
        _ = await Assert.That((attempted.Count, attempted[0], attempted[1])).IsEqualTo((2, "a-first", "a-unknown"));
        _ = await Assert.That((results[1].GroupId, results[1].RemovedCount, results[1].Succeeded)).IsEqualTo(("group-b", 2L, true));
    }
}
