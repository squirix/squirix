using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.E2ETests.Cluster.AtomicRemoveHistory;

namespace Squirix.E2ETests.Cluster;

/// <summary>Nightly controls for the joint two-key witness.</summary>
public sealed class RegisterAtomicRemoveTests
{
    /// <summary>Each projection is plausible, but absence before presence forbids a single deletion point.</summary>
    [Test]
    public async Task RejectsTornObservation()
    {
        var remove = new Observation(1, 6, Action.Remove, 2);
        var absent = new Observation(2, 3, Action.ReadFirst, 0);
        var present = new Observation(4, 5, Action.ReadSecond, 2);
        _ = await Assert.That(Witness([remove, absent])).IsNotNull();
        _ = await Assert.That(Witness([remove, present])).IsNotNull();
        _ = await Assert.That(Witness([remove, absent, present])).IsNull();
        _ = await Assert.That(Witness([remove, absent with { End = 5 }, present with { End = 3, Start = 1 }])).IsNull();
        _ = await Assert.That(Witness([remove, absent with { End = 5 }, present with { Start = 3, End = 4 }])).IsNotNull();
    }

    /// <summary>An uncertain operation can change both members or neither.</summary>
    [Test]
    public async Task UnknownDoesNotAdmitPartialEffects()
    {
        var unknown = new Observation(1, 2, Action.Unknown, 0);
        var first = new Observation(3, 4, Action.ReadFirst, 0);
        var second = new Observation(5, 6, Action.ReadSecond, 0);
        _ = await Assert.That(Witness([unknown, first, second])).IsNotNull();
        _ = await Assert.That(Witness([unknown, first with { Result = 1 }, second with { Result = 2 }])).IsNotNull();
        _ = await Assert.That(Witness([unknown, first, second with { Result = 2 }])).IsNull();
        _ = await Assert.That(Witness([unknown with { Kind = Action.Rejected }, first, second])).IsNull();
    }

    /// <summary>Two overlapping successful calls cannot both remove the same members.</summary>
    [Test]
    public async Task ExactlyOneWinner()
    {
        var left = new Observation(1, 4, Action.Remove, 2);
        var right = new Observation(2, 3, Action.Remove, 2);
        _ = await Assert.That(Witness([left, right])).IsNull();
        _ = await Assert.That(Witness([left, right with { Result = 0 }])).IsNotNull();
        _ = await Assert.That(Witness([left with { Result = 1 }, right with { Result = 1 }])).IsNull();
    }
}
