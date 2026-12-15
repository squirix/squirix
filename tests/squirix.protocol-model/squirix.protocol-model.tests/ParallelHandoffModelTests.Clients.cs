using System;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

public sealed partial class ParallelHandoffModelTests
{
    /// <summary>Checks client history across freeze, decision, publication and a later overwrite.</summary>
    [Test]
    public async Task ClientTraceRejectsStaleOrLostValues()
    {
        var source = Guid.NewGuid();
        var target = Guid.NewGuid();
        var model = new SlotRangeTrace([new SlotRangeObservation(7, source, 1, 0, 0, 0, false)]);
        var write = new SlotClientOperation(7, source, 1, 0, "resp", "key", "SET", "ack", "first");
        _ = await Assert.That(model.AcceptClient(write)).IsTrue();
        _ = await Assert.That(model.Reserve(7, 8, source, target, 1, 11)).IsTrue();
        _ = await Assert.That(model.Begin(7, 11, 0, 12)).IsTrue();
        _ = await Assert.That(model.Freeze(7, 13)).IsFalse();
        _ = await Assert.That(model.Freeze(7, 12)).IsTrue();
        var held = write with { Attempt = 12 };
        _ = await Assert.That(model.AcceptClient(held)).IsFalse();
        _ = await Assert.That(model.AcceptClient(held with { Result = "refused" })).IsTrue();
        _ = await Assert.That(model.Decide(7, 11, 12)).IsTrue();
        _ = await Assert.That(model.AcceptClient(held with { Group = target, Epoch = 2 })).IsFalse();
        _ = await Assert.That(model.AcceptClient(held with { Command = "GET", Result = "value" })).IsFalse();
        _ = await Assert.That(model.Publish(7, 11, 12, 14, true)).IsTrue();
        var read = write with { Group = target, Epoch = 2, Command = "GET", Result = "value" };
        _ = await Assert.That(model.AcceptClient(read)).IsTrue();
        _ = await Assert.That(model.AcceptClient(read with { Result = "miss", Value = null })).IsFalse();
        _ = await Assert.That(model.AcceptClient(write with { Value = "stale" })).IsFalse();
        _ = await Assert.That(model.AcceptClient(read with { Epoch = 1 })).IsFalse();
        _ = await Assert.That(model.AcceptClient(read with { Attempt = 12 })).IsFalse();
        _ = await Assert.That(model.AcceptClient(write with { Group = target, Epoch = 2, Value = "second" })).IsTrue();
        _ = await Assert.That(model.AcceptClient(read)).IsFalse();
        _ = await Assert.That(model.AcceptClient(read with { Value = "second" })).IsTrue();
    }

    /// <summary>Rejects double creation and cross-namespace observations for the same key.</summary>
    [Test]
    public async Task ClientTraceRejectsDuplicateCreates()
    {
        var source = Guid.NewGuid();
        var model = new SlotRangeTrace([new SlotRangeObservation(7, source, 1, 0, 0, 0, false)]);
        var create = new SlotClientOperation(7, source, 1, 0, "default", "key", "ADD", "ack", "first");
        _ = await Assert.That(model.AcceptClient(create)).IsTrue();
        _ = await Assert.That(model.AcceptClient(create with { Value = "second" })).IsFalse();
        _ = await Assert.That(model.AcceptClient(create with { Group = Guid.NewGuid() })).IsFalse();
        _ = await Assert.That(model.AcceptClient(create with { Result = "exists" })).IsTrue();
        var read = create with { Command = "GET", Result = "value" };
        _ = await Assert.That(model.AcceptClient(read)).IsTrue();
        _ = await Assert.That(model.AcceptClient(read with { Cache = "resp" })).IsFalse();
        _ = await Assert.That(model.AcceptClient(read with { Cache = "resp", Result = "miss", Value = null })).IsTrue();
    }
}
