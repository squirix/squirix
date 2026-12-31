using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Ready;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Verifies WAL byte accounting independently of the number of available lane slots.</summary>
[Immutable]
public sealed class WalAdmissionBudgetTests
{
    /// <summary>Only a complete reservation including the next segment header may consume the remaining quota.</summary>
    /// <param name="remaining">Bytes available relative to the exact cost of two reservations.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(1)]
    public async Task ExactBudgetAcrossLanes(int remaining, CancellationToken token)
    {
        const int payload = 128;
        const int used = 400;
        var cost = payload + WalBlockHeader.Size + WalBlockHeader.TrailerSize + WalBlockHeader.Segment.Length;
        var disk = used + (2 * cost) + remaining;
        var queue = new WalReadyQueue(2, 4, 65536, disk, cost, TimeProvider.System);
        queue.RestoreDisk(used);

        _ = await Assert.That(queue.TryTake(0, payload, 1, token, out var first)).IsTrue();
        var retained = queue.MemoryBytes;
        _ = await Assert.That(queue.TryTake(0, payload, 1, token, out var busy)).IsFalse();
        _ = await Assert.That(busy).IsNull();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(retained);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(used + cost);
        var admitted = queue.TryTake(1, payload, 1, token, out var second);
        _ = await Assert.That(admitted).IsEqualTo(remaining >= 0);
        _ = await Assert.That(second != null).IsEqualTo(admitted);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(used + ((admitted ? 2 : 1) * cost));
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(admitted ? retained * 2 : retained);

        first!.Abort();
        second?.Abort();
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(used);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.TryTake(1, payload, 1, token, out var retry)).IsTrue();
        retry!.Abort();
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(used);
    }
}
