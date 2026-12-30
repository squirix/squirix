using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangeExpansionSetup;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Holds the first quorum reads open while another source plans its move.</summary>
public sealed class RangeParallelHandoffTests
{
    /// <summary>The second source starts before the first finishes only if the disk is still healthy after planning.</summary>
    /// <param name="busy">Whether pressure appears during the second inventory scan.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RechecksDiskBeforeOverlappingSources(bool busy, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var catalog = ParallelPlan();
        var sources = new HashSet<Guid>();
        var scans = 0;
        var load = HandoffPressure.None;
        var peers = new RangeHandoffDriver.Peers(
            ReadAsync,
            static (_, _, _) => throw new InvalidOperationException(),
            (command, _) =>
            {
                catalog = Apply(catalog, command.Range!);
                clock.Advance(TimeSpan.FromSeconds(1));
                return Task.FromResult(catalog);
            },
            static (_, _) => throw new InvalidOperationException())
        {
            PlanAsync = (_, _, _, _) =>
            {
                if (++scans == 2 && busy)
                    load = HandoffPressure.Storage;
                return Task.FromResult(default(RangeBatchFrontier));
            },
            CanReserve = (state, _) => RangeBatchScheduler.AllowsReservation(state, load),
        };

        using var term = CancellationTokenSource.CreateLinkedTokenSource(token);
        var worker = new RangeHandoffWorker(clock, "alpha", 2, peers);
        var running = worker.RunAsync(() => catalog, () => new CatalogHandoffLoad.Sample(load), term.Token);
        try
        {
            _ = await Assert.That(scans).IsEqualTo(2);
            _ = await Assert.That(sources.Count).IsEqualTo(busy ? 1 : 2);
        }
        finally
        {
            await term.CancelAsync();
            await running;
        }

        var recovered = RangeHandoffWorker.Pending(catalog);
        _ = await Assert.That(recovered.Count).IsEqualTo(busy ? 1 : 2);
        foreach (var work in recovered)
            _ = await Assert.That(sources.Contains(work.Identity.Parent.Owner)).IsTrue();

        async Task<RangeTransferRecord?> ReadAsync(Guid group, RangeTransferIdentity id, CancellationToken cancellation)
        {
            if (group == id.Parent.Owner)
                _ = sources.Add(group);
            await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, clock, cancellation);
            return null;
        }
    }
}
