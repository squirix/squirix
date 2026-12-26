#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include performance-guard/OptimizationJson.cs
#:include performance-guard/OptimizationSample.cs
#:include performance-guard/OptimizationPlan.cs
#:include performance-guard/OptimizationPairs.cs

using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using Squirix.Tools;

if (args.Length is < 1 or > 2)
{
    await Console.Error.WriteLineAsync("Expected plan.json and optional chronological samples.json.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

try
{
    var input = await File.ReadAllBytesAsync(args[0], CancellationToken.None).ConfigureAwait(false);
    if (JsonSerializer.Deserialize(input, OptimizationJson.Default.OptimizationPlan) is not { } plan)
        throw new InvalidDataException("Missing optimization plan.");

    OptimizationPairs.Validate(plan);
    if (args.Length == 1)
    {
        foreach (var parentFirst in OptimizationPairs.Order(plan.Seed))
            await Console.Out.WriteLineAsync((parentFirst ? "parent candidate" : "candidate parent").AsMemory(), CancellationToken.None).ConfigureAwait(false);

        return 0;
    }

    var data = await File.ReadAllBytesAsync(args[1], CancellationToken.None).ConfigureAwait(false);
    if (JsonSerializer.Deserialize(data, OptimizationJson.Default.OptimizationSampleArray) is not { } samples)
        throw new InvalidDataException("Missing optimization samples.");

    var improved = OptimizationPairs.Improved(plan, samples);
    await Console.Out.WriteLineAsync((improved ? "Repeatable metric gain. Verify source reports before retention." : "No repeatable gain above noise.").AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return improved ? 0 : 1;
}
catch (Exception error) when (error is IOException or InvalidDataException or JsonException or OverflowException)
{
    await Console.Error.WriteLineAsync(error.Message.AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}
