using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Diagnostics;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks diagnostic rendering independently of the test runner's stdout filters.</summary>
public sealed class FailureTraceTests
{
    /// <summary>A successful run discards its tail without invoking a formatter.</summary>
    [Test]
    public async Task PassingTestDoesNotRenderEvents()
    {
        var output = new List<string>();
        var trace = new FailureTrace<int>(static _ => throw new InvalidOperationException("Unexpected rendering."));
        trace.Record(1);
        trace.Finish(output.Add, TestState.Passed);
        trace.Finish(output.Add, TestState.Failed);
        _ = await Assert.That(output).IsEmpty();
    }

    /// <summary>A failed run reports omitted events and emits the most recent ones in order.</summary>
    /// <param name="outcome">The terminal state reported by the runner.</param>
    [Test]
    [Arguments(TestState.Failed)]
    [Arguments(TestState.Timeout)]
    [Arguments(TestState.Cancelled)]
    public async Task ReportsBoundedTail(TestState outcome)
    {
        var output = new List<string>();
        var trace = new FailureTrace<int>(static number => number.ToString(CultureInfo.InvariantCulture));
        for (var i = 0; i < 130; i++)
            trace.Record(i);
        trace.Finish(output.Add, outcome);
        _ = await Assert.That(output.Count).IsEqualTo(129);
        _ = await Assert.That(output[0]).IsEqualTo("Earlier events omitted: 2");
        for (var i = 2; i < 130; i++)
            _ = await Assert.That(output[i - 1]).IsEqualTo(i.ToString(CultureInfo.InvariantCulture));
    }
}
