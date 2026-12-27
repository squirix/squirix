using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Server.TestKit;
using Squirix.StressTests.Fixtures;
using Squirix.StressTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.StressTests;

/// <summary>Concurrent mixed-mutation contention over a fixed key set, asserting client-visible correctness invariants.</summary>
[Property(StressTrait.TraitName, StressTrait.TraitValue)]
[Immutable]
public sealed class MixedMutationStressTests : LoadTestBase
{
    private static readonly string[] WriterValues = CreateWriterValues(string.Empty);

    private static readonly string[] WriterValuesV2 = CreateWriterValues("-v2");

    /// <summary>
    /// Races concurrent TryAdd then Insert over a shared key set and asserts a single add winner per key
    /// and a converged final value drawn from the writer set.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    public async Task ConcurrentMixedMutationsStayConsistent(CancellationToken cancellationToken)
    {
        var profile = LoadProfiles.MixedMutation;
        using var deadline = CreateDeadline(profile, cancellationToken);
        var token = deadline.Token;

        var keys = CreateKeySet(LoadProfiles.ScaleOperations(50));
        const string name = nameof(ConcurrentMixedMutationsStayConsistent);
        await using var cluster = await HostedCluster.StartSingleNodeAsync(name, timeProvider: TimeProvider.System, cancellationToken: token);

        var caches = await ConnectOrderCachesAsync(cluster, profile.Writers, token);
        var addSuccesses = await RunTryAddContentionAsync(caches, keys, profile, token);
        await AssertSingleTryAddWinnerPerKeyAsync(keys, addSuccesses);

        var expectedValues = BuildWriterValues(profile.Writers, WriterValuesV2);
        await RunInsertContentionAsync(caches, keys, profile, token);
        await AssertConvergedValuesAsync(caches[0], keys, expectedValues, token);
    }

    private static async Task AssertConvergedValuesAsync(ICache<object?> cache, string[] keys, HashSet<string> expectedValues, CancellationToken token)
    {
        for (var k = 0; k < keys.Length; k++)
            await AssertKeyConvergedAsync(cache, keys[k], expectedValues, token);
    }

    private static async Task AssertKeyConvergedAsync(ICache<object?> cache, string key, HashSet<string> expectedValues, CancellationToken token)
    {
        var entry = await cache.GetEntryAsync(key, token);
        _ = await Assert.That(entry.Found).IsTrue();
        var valueText = (await Assert.That(entry.Value).IsTypeOf<string>())!;
        _ = await Assert.That(expectedValues).Contains(valueText);

        var reread = await cache.GetEntryAsync(key, token);
        _ = await Assert.That(reread.Found).IsTrue();
        _ = await Assert.That(reread.Value).IsEqualTo(entry.Value);
    }

    private static async Task AssertSingleTryAddWinnerPerKeyAsync(string[] keys, int[] addSuccesses)
    {
        for (var k = 0; k < keys.Length; k++)
            _ = await Assert.That(addSuccesses[k]).IsEqualTo(1);
    }

    private static HashSet<string> BuildWriterValues(int writers, string[] writerValues)
    {
        var expectedValues = new HashSet<string>(StringComparer.Ordinal);
        for (var w = 0; w < writers; w++)
            _ = expectedValues.Add(writerValues[w]);

        return expectedValues;
    }

    private static async Task<ICache<object?>[]> ConnectOrderCachesAsync(HostedCluster cluster, int writers, CancellationToken token)
    {
        var clients = await ConnectClientsAsync(cluster, writers, "nodeA", token);
        var caches = new ICache<object?>[clients.Count];
        for (var i = 0; i < clients.Count; i++)
            caches[i] = await clients[i].GetCacheAsync<object?>("orders", token);

        return caches;
    }

    private static string[] CreateKeySet(int keyCount)
    {
        var keys = new string[keyCount];
        for (var k = 0; k < keyCount; k++)
            keys[k] = NodeInvariantIndexStrings.FormatPrefixed("mixed", k);

        return keys;
    }

    private static string[] CreateWriterValues(string suffix)
    {
        var values = new string[32];
        for (var w = 0; w < values.Length; w++)
            values[w] = $"w{NodeInvariantIndexStrings.Format(w)}{suffix}";

        return values;
    }

    private static Task RunInsertContentionAsync(ICache<object?>[] caches, string[] keys, LoadProfile profile, CancellationToken token)
    {
        var runner = new InsertContentionRunner(caches, keys, WriterValuesV2, token);
        return RunWritersAsync(profile.Writers, runner.RunAsync, profile.Budget, token);
    }

    private static async Task<int[]> RunTryAddContentionAsync(ICache<object?>[] caches, string[] keys, LoadProfile profile, CancellationToken token)
    {
        var addSuccesses = new int[keys.Length];
        var runner = new TryAddContentionRunner(caches, keys, WriterValues, addSuccesses, token);
        await RunWritersAsync(profile.Writers, runner.RunAsync, profile.Budget, token);

        return addSuccesses;
    }

    /// <summary>
    /// Named stress workloads. Operation counts scale with <c language="csharp">SQUIRIX_STRESS_SCALE</c> so the repeat runner can dial
    /// intensity without recompiling; DEBUG builds default to a low scale to keep local runs fast.
    /// </summary>
    private static class LoadProfiles
    {
        private const string ScaleVariable = "SQUIRIX_STRESS_SCALE";

        /// <summary>Gets the mixed-mutation contention workload over a fixed key set.</summary>
        internal static LoadProfile MixedMutation { get; } = new(6, TimeSpan.FromSeconds(120));

        /// <summary>Gets the effective operation-count multiplier.</summary>
        private static double Scale { get; } = ResolveScale();

        /// <summary>Scales a base operation count by <see cref="Scale" />, never returning less than one.</summary>
        /// <param name="baseOperations">The unscaled operation count.</param>
        /// <returns>The scaled operation count.</returns>
        internal static int ScaleOperations(int baseOperations)
        {
            var scaled = Convert.ToInt32(Math.Round(baseOperations * Scale, MidpointRounding.AwayFromZero));
            return Math.Max(1, scaled);
        }

        private static double ResolveScale()
        {
#if DEBUG
            const double defaultScale = 0.1d;
#else
            const double defaultScale = 1d;
#endif
            var rawScale = Environment.GetEnvironmentVariable(ScaleVariable);
            _ = double.TryParse(rawScale, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed);
            return parsed > 0d ? parsed : defaultScale;
        }
    }

    [Immutable]
    private sealed class InsertContentionRunner
    {
        private readonly ICache<object?>[] _caches;
        private readonly string[] _keys;
        private readonly CancellationToken _token;
        private readonly string[] _writerValues;

        internal InsertContentionRunner(ICache<object?>[] caches, string[] keys, string[] writerValues, CancellationToken token)
        {
            _caches = caches;
            _keys = keys;
            _writerValues = writerValues;
            _token = token;
            RunAsync = RunCoreAsync;
        }

        internal Func<int, Task> RunAsync { get; }

        private async Task RunCoreAsync(int writer)
        {
            var cache = _caches[writer];
            var value = _writerValues[writer];
            for (var k = 0; k < _keys.Length; k++)
                await cache.SetAsync(_keys[k], value, cancellationToken: _token);
        }
    }

    [Immutable]
    private sealed class TryAddContentionRunner
    {
        private readonly int[] _addSuccesses;
        private readonly ICache<object?>[] _caches;
        private readonly string[] _keys;
        private readonly CancellationToken _token;
        private readonly string[] _writerValues;

        internal TryAddContentionRunner(ICache<object?>[] caches, string[] keys, string[] writerValues, int[] addSuccesses, CancellationToken token)
        {
            _caches = caches;
            _keys = keys;
            _writerValues = writerValues;
            _addSuccesses = addSuccesses;
            _token = token;
            RunAsync = RunCoreAsync;
        }

        internal Func<int, Task> RunAsync { get; }

        private async Task RunCoreAsync(int writer)
        {
            var cache = _caches[writer];
            var value = _writerValues[writer];
            for (var k = 0; k < _keys.Length; k++)
            {
                if (await cache.TryAddAsync(_keys[k], value, cancellationToken: _token))
                    _ = Interlocked.Increment(ref _addSuccesses[k]);
            }
        }
    }
}
