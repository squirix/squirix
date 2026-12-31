using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.RegisterTestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

/// <summary>Independent controls for the complete register checker.</summary>
public sealed class RegisterLinearizabilityTests
{
    /// <summary>Missing, inconclusive and out-of-order responses must never look like consistency failures or successes.</summary>
    /// <param name="response">The worker's response for request 4.</param>
    [Test]
    [Arguments(null)]
    [Arguments("KNOSSOS 4 UNKNOWN")]
    [Arguments("KNOSSOS 3 PASS")]
    [Arguments("KNOSSOS 5 REJECT")]
    public async Task InvalidVerdictFailsReplay(string? response)
    {
        InvalidDataException? failure = null;
        try
        {
            _ = Knossos.ParseVerdict(response, 4);
        }
        catch (InvalidDataException error)
        {
            failure = error;
        }

        _ = await Assert.That(failure).IsNotNull();
    }

    /// <summary>A canceled check never reports a passing or failing consistency verdict.</summary>
    [Test]
    public async Task CancellationDoesNotProduceVerdict()
    {
        using var cancellation = new CancellationTokenSource();
        await cancellation.CancelAsync();
        OperationCanceledException? failure = null;
        try
        {
            _ = await RegisterLinearizability.CheckAsync([], [], cancellation.Token);
        }
        catch (OperationCanceledException exception)
        {
            failure = exception;
        }

        var caughtException = await Assert.That(failure).IsNotNull();
        _ = await Assert.That(caughtException.CancellationToken).IsEqualTo(cancellation.Token);
    }

    /// <summary>Either concurrent write may win, but an overwritten value cannot reappear.</summary>
    /// <param name="token">Cancels the linearizability search.</param>
    [Test]
    public async Task ContestedCallsRequireOneJointOrder(CancellationToken token)
    {
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        RegisterWrite a = new("k", 1, 1, 4, true) { Stamp = new RegisterStamp(first, "a", 1, 4, false) };
        RegisterWrite b = new("k", 2, 2, 3, true) { Stamp = new RegisterStamp(second, "b", 2, 3, false) };
        RegisterRead one = new("k", 5, 6, 1);
        RegisterRead two = new("k", 7, 8, 2);
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([a, b], [one], token)).IsEmpty();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([a, b], [two], token)).IsEmpty();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([a, b], [one, two], token)).HasSingleItem();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([a, b with { Value = 1 }], [one], token)).HasSingleItem();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([a, b with { Stamp = b.Stamp with { Client = first } }], [one], token)).HasSingleItem();
        var third = new RegisterWrite("k", 3, 5, 6, true)
        {
            Stamp = new RegisterStamp(first, "c", 5, 6, false),
        };
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([a, b, third], [two], token)).HasSingleItem();
    }

    /// <summary>Ambiguous writes can be omitted, applied late, or observed before a later acknowledged write.</summary>
    /// <param name="first">The first observation.</param>
    /// <param name="second">The second observation.</param>
    /// <param name="valid">Whether the history has a legal sequential explanation.</param>
    [Test]
    [Arguments(2L, 2L, true)]
    [Arguments(2L, 1L, true)]
    [Arguments(1L, 2L, false)]
    [Arguments(0L, 2L, false)]
    public async Task ModelsAmbiguousCompletion(long first, long second, bool valid)
    {
        RegisterWrite[] writes = [new("k", 1, 10, 20, false), new("k", 2, 30, 40, true)];
        RegisterRead[] reads = [new("k", 50, 60, first), new("k", 70, 80, second)];
        _ = await Assert.That((await RegisterLinearizability.CheckAsync(writes, reads, CancellationToken.None)).Count == 0).IsEqualTo(valid);
    }

    /// <summary>Invisible failed writes must not multiply the search when a read needs to precede an overlapping write.</summary>
    [Test]
    public async Task OmitsUnobservedAmbiguousWrites()
    {
        var writes = new RegisterWrite[24];
        writes[0] = new RegisterWrite("k", 1, 0, 1, true);
        for (var i = 1; i <= 22; i++)
            writes[i] = new RegisterWrite("k", i + 1, i * 10, (i * 10) + 1, false);
        writes[23] = new RegisterWrite("k", 24, 300, 310, true);
        RegisterRead[] reads = [new("k", 305, 315, 1), new("k", 320, 330, 24)];
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, reads, cancellation.Token)).IsEmpty();
    }

    /// <summary>Keys have independent initial states, even when another key wrote the observed value.</summary>
    [Test]
    public async Task PartitionsByKeyAndAcceptsEmptyHistory()
    {
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([], [], CancellationToken.None)).IsEmpty();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([new RegisterWrite("a", 1, 10, 20, true)], [new RegisterRead("b", 30, 40, 0)], CancellationToken.None)).IsEmpty();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync([new RegisterWrite("a", 1, 10, 20, true)], [new RegisterRead("b", 30, 40, 1)], CancellationToken.None)).HasSingleItem();
    }

    /// <summary>A timed-out write cannot be undone by an acknowledged write already observed before it.</summary>
    [Test]
    public async Task RejectsResurrectionAfterLateWrite()
    {
        RegisterWrite[] writes = [new("k", 1, 10, 20, false), new("k", 2, 30, 40, true)];
        RegisterRead[] reads = [new("k", 50, 60, 2), new("k", 70, 80, 1), new("k", 90, 100, 2)];
        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, reads, CancellationToken.None)).HasSingleItem();
    }

    /// <summary>Equal endpoints overlap, whereas a one-tick gap enforces real-time order.</summary>
    /// <param name="start">The read invocation timestamp.</param>
    /// <param name="valid">Whether observing the initial value is legal.</param>
    [Test]
    [Arguments(20L, true)]
    [Arguments(21L, false)]
    public async Task RespectsRealTimeBoundary(long start, bool valid) => _ = await Assert.That(
        (await RegisterLinearizability.CheckAsync([new RegisterWrite("k", 1, 10, 20, true)], [new RegisterRead("k", start, 30, 0)], CancellationToken.None)).Count == 0).IsEqualTo(valid);

    /// <summary>Pruning invisible failed writes must preserve a visible late write and detect its impossible resurrection.</summary>
    [Test]
    public async Task RetainsObservedAmbiguousWrites()
    {
        var writes = new RegisterWrite[24];
        for (var i = 0; i < 23; i++)
            writes[i] = new RegisterWrite("k", i + 1, i * 10, (i * 10) + 1, false);
        writes[23] = new RegisterWrite("k", 24, 300, 310, true);
        RegisterRead[] legal = [new("k", 320, 330, 24), new("k", 340, 350, 1)];
        RegisterRead[] resurrection = [.. legal, new("k", 360, 370, 24)];
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, legal, cancellation.Token)).IsEmpty();
        var violations = await RegisterLinearizability.CheckAsync(writes, resurrection, cancellation.Token);
        _ = await Assert.That(violations).HasSingleItem();
        _ = await Assert.That(violations[0]).Contains("no linearization exists", StringComparison.Ordinal);
    }

    /// <summary>Concurrent observations need not follow invocation order.</summary>
    [Test]
    public async Task SearchesOrdersForOverlappingReads()
    {
        RegisterWrite[] writes = [new("k", 1, 10, 50, true), new("k", 2, 60, 90, true)];
        RegisterRead[] reads = [new("k", 65, 100, 2), new("k", 70, 80, 1)];
        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, reads, CancellationToken.None)).IsEmpty();
    }
}
