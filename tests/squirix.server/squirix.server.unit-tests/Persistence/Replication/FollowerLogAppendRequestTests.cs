using System;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Checks the boundary between the leader's inline entries and received batches.</summary>
public sealed class FollowerLogAppendRequestTests : ServerUnitTestBase
{
    /// <summary>A heartbeat and a sliced batch never include entries outside the supplied window.</summary>
    [Test]
    public async Task AppendHonorsWindow()
    {
        FollowerLogEntry[] entries = [new(1, 2, default), new(2, 2, default), new(3, 2, default), new(4, 2, default)];
        var empty = new FollowerLogAppendRequest("a", 2, 1, 2, 1, entries.AsMemory(1, 0));
        var single = new FollowerLogAppendRequest("a", 2, 1, 2, 1, entries.AsMemory(1, 1));
        var pair = new FollowerLogAppendRequest("a", 2, 1, 2, 1, entries.AsMemory(1, 2));
        _ = await Assert.That(empty.Entries.Count).IsEqualTo(0);
        _ = await Assert.That(single.Entries.Count).IsEqualTo(1);
        _ = await Assert.That(single.Entries[0]).IsEqualTo(entries[1]);
        _ = await Assert.That(pair.Entries.Count).IsEqualTo(2);
        _ = await Assert.That(pair.Entries[0]).IsEqualTo(entries[1]);
        _ = await Assert.That(pair.Entries[^1]).IsEqualTo(entries[2]);
    }

    /// <summary>Building an inline append preserves the payload without allocating a container.</summary>
    [Test]
    public async Task InlineAppendDoesNotAllocate()
    {
        var entry = new FollowerLogEntry(2, 2, new byte[] { 1, 2 });
        _ = Inline(in entry);
        var before = GC.GetAllocatedBytesForCurrentThread();
        var request = Inline(in entry);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        _ = await Assert.That(allocated).IsEqualTo(0L);
        _ = await Assert.That(request.Entries.Count).IsEqualTo(1);
        _ = await Assert.That(request.Entries[0]).IsEqualTo(entry);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static FollowerLogAppendRequest Inline(in FollowerLogEntry entry) => new("a", 2, 1, 2, 1, new OneOrMany<FollowerLogEntry>(entry));
}
