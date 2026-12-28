#:project ../src/squirix.server/Squirix.Server.csproj
#:property PublishAot=false
#:property IsAotCompatible=true
#:property ImplicitUsings=disable
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

var output = Console.Out;
var argv = Environment.GetCommandLineArgs()[1..];
if (argv.Length == 0 || (argv.Length == 1 && (string.Equals(argv[0], "--help", StringComparison.OrdinalIgnoreCase) ||
                                              string.Equals(argv[0], "-h", StringComparison.OrdinalIgnoreCase) ||
                                              string.Equals(argv[0], "-?", StringComparison.OrdinalIgnoreCase))))
{
    await output.WriteLineAsync("sqr-range-distribution — sample key ownership across initial catalog ranges offline.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync(ReadOnlyMemory<char>.Empty, CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync("Usage:".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync("  dotnet run --file tools/sqr-range-distribution.cs -- --groups a,b,c [--sample-size 10000] [--cache default]".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync("Group labels in ordinal sort order represent founding Raft groups. The cache name labels the report only.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync(ReadOnlyMemory<char>.Empty, CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync("Exit codes: 0 ok, 2 usage, 3 internal".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 0;
}

string? groupsCsv = null;
var cacheName = "default";
var sampleSize = 10000;
var argIndex = 0;
while (argIndex < argv.Length)
{
    var a = argv[argIndex];
    if (string.Equals(a, "--groups", StringComparison.OrdinalIgnoreCase))
    {
        if (argIndex + 1 >= argv.Length)
            return await UsageAsync("missing value for --groups").ConfigureAwait(false);

        groupsCsv = argv[argIndex + 1];
        argIndex += 2;
        continue;
    }

    if (string.Equals(a, "--sample-size", StringComparison.OrdinalIgnoreCase))
    {
        if (argIndex + 1 >= argv.Length || !int.TryParse(argv[argIndex + 1], NumberStyles.Integer, CultureInfo.InvariantCulture, out sampleSize) || sampleSize <= 0)
            return await UsageAsync("invalid --sample-size value").ConfigureAwait(false);

        argIndex += 2;
        continue;
    }

    if (string.Equals(a, "--cache", StringComparison.OrdinalIgnoreCase))
    {
        if (argIndex + 1 >= argv.Length)
            return await UsageAsync("missing value for --cache").ConfigureAwait(false);

        cacheName = argv[argIndex + 1];
        argIndex += 2;
        continue;
    }

    return await UsageAsync($"unknown argument '{a}'").ConfigureAwait(false);
}

if (string.IsNullOrWhiteSpace(groupsCsv))
    return await UsageAsync("--groups is required").ConfigureAwait(false);

try
{
    var groups = groupsCsv.Split(',', StringSplitOptions.TrimEntries);
    if (groups.Length is < 1 or > 256)
        return await UsageAsync("--groups requires 1 to 256 founding groups").ConfigureAwait(false);

    Array.Sort(groups, StringComparer.Ordinal);
    var cluster = Guid.NewGuid();
    var ranges = new RangeRoute[groups.Length];
    var distribution = new Dictionary<Guid, int>(groups.Length);
    for (var ordinal = 0; ordinal < groups.Length; ordinal++)
    {
        if (groups[ordinal].Length == 0 || (ordinal > 0 && string.Equals(groups[ordinal], groups[ordinal - 1], StringComparison.Ordinal)))
            return await UsageAsync("--groups requires distinct, nonempty group labels").ConfigureAwait(false);

        var owner = RangeGroupAllocation.InitialGroupId(cluster, ordinal);
        var range = RangeGroupAllocation.InitialRangeId(cluster, ordinal);
        ranges[ordinal] = RangeInitialPlacement.Route(range, owner, ordinal, groups.Length);
        distribution.Add(owner, 0);
    }

    if (!RangeRouteMap.TryCreate(cluster, 1, ranges, out var map))
        throw new InvalidOperationException("The initial catalog ranges do not cover the hash space.");

    for (var i = 0; i < sampleSize; i++)
    {
        var hash = RangePartitioner.Hash($"sample-key-{i.ToString(CultureInfo.InvariantCulture)}");
        distribution[map.Lookup(hash).Owner]++;
    }

    await output.WriteLineAsync("OK: initial range distribution computed".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync($"cache: {cacheName}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync($"partitioner: {RangePartitioner.Version.ToString(CultureInfo.InvariantCulture)}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync($"ranges: {map.Count.ToString(CultureInfo.InvariantCulture)}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync($"sampleSize: {sampleSize.ToString(CultureInfo.InvariantCulture)}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    for (var k = 0; k < groups.Length; k++)
    {
        var key = groups[k];
        var count = distribution[ranges[k].Owner];
        var share = Math.Round(1.0 * count / sampleSize, 6, MidpointRounding.ToEven);
        await output.WriteLineAsync($"group.{key}.count: {count.ToString(CultureInfo.InvariantCulture)}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
        await output.WriteLineAsync($"group.{key}.share: {share.ToString(CultureInfo.InvariantCulture)}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    }

    return 0;
}
catch (InvalidOperationException ex)
{
    await output.WriteLineAsync("ERROR: unexpected internal failure".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync(ex.Message.AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 3;
}
catch (ArgumentException ex)
{
    await output.WriteLineAsync("ERROR: unexpected internal failure".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await output.WriteLineAsync(ex.Message.AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 3;
}

static async Task<int> UsageAsync(string message)
{
    await Console.Out.WriteLineAsync($"ERROR: {message}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}
