using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range resource sampler.</summary>
public sealed class RangeResourceSamplerTests
{
    /// <summary>Checks that joined host separates metadata from zero data and discards skipped windows.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task JoinedHostDiscardsSkippedWindows()
    {
        var clock = new FakeTimeProvider();
        var window = new RangeResourceWindow();
        var catalog = new GroupResourceCounters();
        _ = window.Capture(clock, 0, (100, 0), [], 0, true, catalog);
        clock.Advance(TimeSpan.FromSeconds(10));
        catalog.RecordReplication(12, 0);
        catalog.RecordWrite(32);
        catalog.RecordFlush(8);
        var joined = window.Capture(clock, 5, (100, 0), [], 0, true, catalog);
        _ = await Assert.That(joined.Complete).IsTrue();
        _ = await Assert.That(joined.Groups.Length).IsEqualTo(0);
        _ = await Assert.That(joined.NetworkBytes).IsEqualTo(12L);
        _ = await Assert.That(joined.CatalogNetworkBytes).IsEqualTo(12L);
        _ = await Assert.That(joined.DiskBytes).IsEqualTo(32L);
        _ = await Assert.That(joined.CatalogDiskBytes).IsEqualTo(32L);
        _ = await Assert.That(joined.CatalogFlushTicks).IsEqualTo(8L);
        catalog.RecordWrite(123);
        clock.Advance(TimeSpan.FromSeconds(20));
        var skipped = window.Capture(clock, 30, (100, 0), [], 0, true, catalog);
        _ = await Assert.That(skipped.Complete).IsFalse();
        _ = await Assert.That(skipped.DiskBytes).IsEqualTo(-1L);
        clock.Advance(TimeSpan.FromSeconds(10));
        var quiet = window.Capture(clock, 32, (100, 0), [], 0, true, catalog);
        _ = await Assert.That(quiet.Complete).IsTrue();
        _ = await Assert.That(quiet.DiskBytes).IsEqualTo(0L);
        _ = await Assert.That(quiet.CpuTicks).IsEqualTo(2L);
        window.Reset();
        _ = await Assert.That(window.Capture(clock, 40, (100, 0), [], 0, true, catalog).Complete).IsFalse();
    }

    /// <summary>Checks that tracks worst lag since known clean sample and rejects term or log change.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LagRequiresStableTermAndLog()
    {
        var clock = new FakeTimeProvider();
        var window = new RangeResourceWindow();
        var reading = Reading(1);
        var lagging = reading with
        {
            Status = reading.Status with { LastAppliedIndex = 7, Peers = [new ReplicaPeerStatus("b", "ready", 5), new ReplicaPeerStatus("c", "ready", 1)] },
        };
        _ = Capture(reading);
        var sample = Capture(lagging);
        _ = await Assert.That(sample.Groups[0].LagEntries).IsEqualTo(5L);
        _ = await Assert.That(sample.Groups[0].LagTicks).IsEqualTo(TimeSpan.FromSeconds(1).Ticks);
        _ = await Assert.That(Capture(lagging).Groups[0].LagTicks).IsEqualTo(TimeSpan.FromSeconds(2).Ticks);
        var stale = Capture(lagging with { View = new GroupLeaderView(true, false, false, 4, 4, new LeaderRoute("b", 4)) });
        _ = await Assert.That(stale.Groups[0].LeaderId).IsNull();
        _ = await Assert.That(stale.Groups[0].LagTicks).IsEqualTo(-1L);
        _ = await Assert.That(stale.Complete).IsFalse();
        var follower = reading with
        {
            View = new GroupLeaderView(true, false, false, 4, 4, new LeaderRoute("b", 4)),
            Status = reading.Status with
            {
                CurrentTerm = 4,
                ObservedTerm = 4,
                HasAuthority = false,
                IsLeader = false,
                ReportsCopies = false,
                WriteQuorumAvailable = false,
                Peers = [],
            },
        };
        _ = await Assert.That(Capture(follower).Complete).IsFalse();
        var stable = Capture(follower);
        _ = await Assert.That(stable.Groups[0].LeaderId).IsEqualTo("b");
        _ = await Assert.That(stable.Groups[0].Term).IsEqualTo(4UL);
        _ = await Assert.That(stable.Complete).IsTrue();
        var reopened = Capture(follower with { Counters = new GroupResourceCounters() });
        _ = await Assert.That(reopened.Complete).IsFalse();
        _ = await Assert.That(reopened.DiskBytes).IsEqualTo(-1L);
        return;

        RangeHostResources Capture(RangeResourceWindow.Input item)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            return window.Capture(clock, 30, (100, 0), [item], 1, true);
        }
    }

    /// <summary>Checks that stable leader cannot report complete from lost quorum or retained matches.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LostQuorumInvalidatesLeaderReport()
    {
        var clock = new FakeTimeProvider();
        var window = new RangeResourceWindow();
        var healthy = Reading(1);
        _ = window.Capture(clock, 0, (100, 0), [healthy], 1, true);
        var status = healthy.Status;
        ReplicaStatusSnapshot[] rejected =
        [
            status with { HasMajorityContact = false },
            status with { WriteQuorumAvailable = false },
            status with { MemberState = GroupMemberState.Unseeded },
            status with { MemberState = GroupMemberState.Incomplete },
            status with { Peers = [new ReplicaPeerStatus("b", "ready", 0), new ReplicaPeerStatus("c", "recovering", 0)] },
            status with { Peers = [new ReplicaPeerStatus("b", "catching-up", 0), new ReplicaPeerStatus("c", "ready", 0)] },
            status with { Peers = [new ReplicaPeerStatus("b", "ready", 0)] },
        ];
        foreach (var broken in rejected)
        {
            var input = healthy with { Status = broken };
            for (var i = 0; i < 2; i++)
            {
                clock.Advance(TimeSpan.FromSeconds(10));
                var sample = window.Capture(clock, 0, (100, 0), [input], 1, true);
                _ = await Assert.That(sample.Complete).IsFalse();
                _ = await Assert.That(sample.Groups[0].Complete).IsFalse();
                _ = await Assert.That(sample.Groups[0].LagTicks).IsEqualTo(-1L);
            }
        }
    }

    /// <summary>Checks that missing sources or missing group cannot report an idle host.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task MissingEvidenceCannotProveIdle(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var sampler = new RangeResourceSampler(clock, null, null, null, null, null);
        _ = await Assert.That(await sampler.CaptureAsync(token)).IsEqualTo(RangeHostResources.Missing);
        var window = new RangeResourceWindow();
        var input = Reading(1);
        _ = window.Capture(clock, 0, (100, 0), [input], 1, true);
        clock.Advance(TimeSpan.FromSeconds(10));
        var missing = window.Capture(clock, 10, (100, 0), [input], 2, true);
        _ = await Assert.That(missing.NetworkBytes).IsEqualTo(-1L);
        _ = await Assert.That(missing.DiskBytes).IsEqualTo(-1L);
        _ = await Assert.That(missing.Complete).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(10));
        var offline = window.Capture(clock, 20, (100, 0), [input], 1, false);
        _ = await Assert.That(offline.Complete).IsFalse();
        _ = await Assert.That(offline.Groups[0].NetworkBytes).IsEqualTo(-1L);
    }

    /// <summary>Checks that captures interval totals and peak without carrying prior traffic.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task WindowTotalsAndPeakExcludePastTraffic()
    {
        var clock = new FakeTimeProvider();
        var window = new RangeResourceWindow();
        var first = Reading(1);
        var second = Reading(2);
        first.Counters.RecordWrite(9999);
        var baseline = window.Capture(clock, 90, (100, 50), [first, second], 2, true);
        _ = await Assert.That(baseline.Complete).IsFalse();
        _ = await Assert.That(baseline.CpuTicks).IsEqualTo(-1L);
        _ = await Assert.That(baseline.DiskBytes).IsEqualTo(-1L);
        clock.Advance(TimeSpan.FromSeconds(10));
        first.Counters.RecordWrite(500);
        first.Counters.RecordFlush(40);
        first.Counters.RecordFlush(10);
        second.Counters.RecordWrite(1000);
        second.Counters.RecordFlush(15);
        var entries = new OneOrMany<FollowerLogEntry>(
            [
                new FollowerLogEntry(7, 3, new byte[8]),
                new FollowerLogEntry(8, 3, Encoding.UTF8.GetBytes("SQR3\u0001\u0001\u0001\u0002A")),
            ]);
        ReplicaTraffic.Record(first.Counters, in entries);
        second.Counters.RecordReplication(4, 0);
        var active = window.Capture(clock, 190, (120, 55), [second, first], 2, true);
        _ = await Assert.That(active.Complete).IsTrue();
        _ = await Assert.That(active.WindowTicks).IsEqualTo(TimeSpan.FromSeconds(10).Ticks);
        _ = await Assert.That(active.CpuTicks).IsEqualTo(100L);
        _ = await Assert.That(active.ResidentBytes).IsEqualTo(120L);
        _ = await Assert.That(active.BackedBytes).IsEqualTo(55L);
        _ = await Assert.That(active.DiskBytes).IsEqualTo(1500L);
        _ = await Assert.That(active.FlushTicks).IsEqualTo(40L);
        _ = await Assert.That(active.NetworkBytes).IsEqualTo(21L);
        _ = await Assert.That(active.TransferBytes).IsEqualTo(9L);
        _ = await Assert.That(active.Groups[0].GroupId).IsEqualTo(first.Id);
        _ = await Assert.That(active.Groups[0].NetworkBytes).IsEqualTo(17L);
        _ = await Assert.That(active.Groups[1].FlushTicks).IsEqualTo(15L);
        clock.Advance(TimeSpan.FromSeconds(10));
        var quiet = window.Capture(clock, 191, (120, 55), [first, second], 2, true);
        _ = await Assert.That(quiet.Complete).IsTrue();
        _ = await Assert.That(quiet.NetworkBytes).IsEqualTo(0L);
        _ = await Assert.That(quiet.DiskBytes).IsEqualTo(0L);
        _ = await Assert.That(quiet.FlushTicks).IsEqualTo(0L);
    }

    private static RangeResourceWindow.Input Reading(int number)
    {
        var id = new Guid(number, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        var status = new ReplicaStatusSnapshot("a", id.ToString("N"), 3, 3, 3, 10, 10, 10, true, true, true, true, true, GroupMemberState.Complete)
        {
            HasAuthority = true,
            ReportsCopies = true,
            WriteQuorumAvailable = true,
            Peers = [new ReplicaPeerStatus("b", "ready", 0), new ReplicaPeerStatus("c", "ready", 0)],
        };
        return new RangeResourceWindow.Input(id, status, new GroupLeaderView(true, true, false, 3, 3, default), new GroupResourceCounters());
    }
}
