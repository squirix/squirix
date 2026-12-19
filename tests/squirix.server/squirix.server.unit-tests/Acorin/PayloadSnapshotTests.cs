using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks the lifetime and invalidation of Acorin response snapshots.</summary>
public sealed class PayloadSnapshotTests
{
    /// <summary>Repeated reads share a snapshot. Replacement preserves its bytes and invalidates the cached record.</summary>
    [Test]
    public async Task ReusesSnapshotUntilReplacement()
    {
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var reference = store.Write(SlotValue.FromText("first"), default);
        var first = store.Read(reference);
        var reread = store.Read(reference);
        _ = await Assert.That(first.Memory.Equals(reread.Memory)).IsTrue();

        var updated = store.Write(SlotValue.FromText("second"), reference);
        var replacement = store.Read(updated);
        _ = await Assert.That(replacement.Memory.Span.SequenceEqual("second"u8)).IsTrue();
        _ = await Assert.That(first.Memory.Span.SequenceEqual("first"u8)).IsTrue();

        store.Remove(updated);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((store, updated), static state => _ = state.store.Read(state.updated));
    }
}
