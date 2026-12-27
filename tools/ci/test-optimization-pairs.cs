#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include performance-guard/OptimizationSample.cs
#:include performance-guard/OptimizationPlan.cs
#:include performance-guard/OptimizationPairs.cs

using System;
using System.Globalization;
using System.IO;
using System.Threading;
using Squirix.Tools;

var plan = new OptimizationPlan(new string('a', 40), new string('b', 40), new string('c', 64), "ns/op", 1285140768, 1m);
var order = OptimizationPairs.Order(plan.Seed);
Check(order.Length == 4 && Array.FindAll(order, static first => first).Length == 2, "The four pairs must be balanced.");
Check(order.AsSpan().SequenceEqual(OptimizationPairs.Order(plan.Seed)), "The order must be reproducible.");

var samples = Trace(plan, 100m, 97m);
Check(OptimizationPairs.Improved(plan, samples), "Expected a repeatable latency improvement.");
Check(!OptimizationPairs.Improved(plan, Trace(plan, 100m, 98m)), "A two percent gain is noise.");
Check(!OptimizationPairs.Improved(plan with { UncertaintyPercent = 3m }, samples), "Measured uncertainty sets the floor.");
var lastCandidate = order[3] ? 7 : 6;
var mixed = Trace(plan, 100m, 90m);
mixed[lastCandidate] = mixed[lastCandidate] with { Value = 99m };
Check(!OptimizationPairs.Improved(plan, mixed), "A weak fourth pair cannot be averaged away.");

var allocation = plan with { Metric = "B/op" };
Check(OptimizationPairs.Improved(allocation, Trace(allocation, 16m, 0m)), "Removing allocations is an improvement.");
Check(!OptimizationPairs.Improved(allocation, Trace(allocation, 0m, 0m)), "Zero to zero is not a gain.");
Check(!OptimizationPairs.Improved(allocation, Trace(allocation, 0m, 1m)), "New allocations cannot improve zero.");
var throughput = plan with { Metric = "ops/s" };
Check(!OptimizationPairs.Improved(throughput, Trace(throughput, 83.333333m, 85m)), "10,200 versus 10,000 is exactly two percent.");
Check(OptimizationPairs.Improved(throughput, Trace(throughput, 100m, 103m)), "Higher throughput should win.");
Check(!OptimizationPairs.Improved(throughput, Trace(throughput, 100m, 102m)), "Throughput ties the noise floor.");
Check(!OptimizationPairs.Improved(throughput, Trace(throughput, 100m, 97m)), "Lower throughput cannot win.");

Reject(plan with { Candidate = plan.Parent }, samples);
Reject(plan with { Candidate = "invalid" }, samples);
Reject(plan with { Metric = "seconds" }, samples);
Reject(plan with { UncertaintyPercent = -1m }, samples);
Reject(plan with { UncertaintyPercent = 100m }, samples);
Reject(plan with { InputHash = new string('F', 64) }, samples);
Reject(plan, samples[..^1]);
Reject(plan, [samples[1], samples[0], .. samples[2..]]);
Reject(plan, Trace(plan, 100m, -1m));
Reject(plan, Trace(plan, 100m, 0m));
Reject(throughput, Trace(throughput, 0m, 100m));
Reject(throughput, samples);
var last = samples[^1];
RejectLast(last with { Run = " " });
RejectLast(last with { Run = samples[0].Run });
RejectLast(last with { Revision = new string('e', 40) });
RejectLast(last with { InputHash = new string('d', 64) });
RejectLast(last with { WarmupSeconds = 29 });
RejectLast(last with { Seconds = 119 });
RejectLast(last with { Completed = 9999 });
RejectLast(last with { Correct = false });
RejectLast(last with { GuardsPassed = false });
var ineffective = Trace(plan, 100m, 100m);
ineffective[^1] = ineffective[^1] with { Correct = false };
Reject(plan, ineffective);

await Console.Out.WriteLineAsync("Optimization pair controls passed.".AsMemory(), CancellationToken.None).ConfigureAwait(false);

void RejectLast(OptimizationSample replacement)
{
    Reject(plan, [.. samples[..^1], replacement]);
}

static OptimizationSample[] Trace(OptimizationPlan plan, decimal parentValue, decimal candidateValue)
{
    var order = OptimizationPairs.Order(plan.Seed);
    var rows = new OptimizationSample[8];
    for (var i = 0; i < rows.Length; i++)
    {
        var parent = order[i / 2] == (i % 2 == 0);
        var value = parent ? parentValue : candidateValue;
        rows[i] = new OptimizationSample(
            i.ToString(CultureInfo.InvariantCulture),
            parent ? plan.Parent : plan.Candidate,
            plan.InputHash,
            30,
            120,
            string.Equals(plan.Metric, "ops/s", StringComparison.Ordinal) ? decimal.ToInt32(decimal.Round(value * 120m, MidpointRounding.ToEven)) : 10000,
            value,
            true,
            true);
    }

    return rows;
}

static void Reject(OptimizationPlan plan, OptimizationSample[] samples)
{
    try
    {
        _ = OptimizationPairs.Improved(plan, samples);
    }
    catch (InvalidDataException)
    {
        return;
    }

    throw new InvalidOperationException("Invalid optimization evidence was accepted.");
}

static void Check(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}
