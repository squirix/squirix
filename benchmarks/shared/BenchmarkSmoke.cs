using System;
using System.Collections.Generic;
using BenchmarkDotNet.Analysers;
using BenchmarkDotNet.Configs;

namespace Squirix.Benchmarks;

/// <summary>Single-invocation smoke runs check execution without evaluating timing quality.</summary>
internal static class BenchmarkSmoke
{
    internal static bool Enabled => string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_BENCHMARK_SMOKE"), "1", StringComparison.Ordinal);

    internal static IConfig CreateConfig()
    {
        if (!Enabled)
            return DefaultConfig.Instance;

        // Change only the local copy. BenchmarkDotNet exposes no RemoveAnalyser method.
        var config = ManualConfig.Create(DefaultConfig.Instance);
        if (config.GetAnalysers() is ICollection<IAnalyser> { IsReadOnly: false } analysers)
            _ = analysers.Remove(MinIterationTimeAnalyser.Default);

        return config;
    }
}
