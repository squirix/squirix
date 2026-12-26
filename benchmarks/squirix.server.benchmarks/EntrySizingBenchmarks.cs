using System;
using System.Threading;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;

namespace Squirix.Server.Benchmarks;

/// <summary>Measures journal sizing without allocating a payload buffer.</summary>
[MemoryDiagnoser]
[ShortRunJob]
public class EntrySizingBenchmarks
{
    private static readonly StoredValue ValueText = StoredValue.FromText("value");
    private readonly ICacheOwner<StoredValue> _cache = BenchmarkCache.CreateStoredValue(TimeProvider.System);

    private readonly NodeCacheEntry<StoredValue> _entry = new(ValueText);

    /// <summary>Measures the encoded entry length.</summary>
    /// <returns>The encoded entry length.</returns>
    [Benchmark]
    public int Measure() => PreparedJournalEntryBase.MeasureEncodedLength(_entry);

    /// <summary>Stores an entry whose caller already owns it.</summary>
    [Benchmark]
    public void SetPrepared() => _cache.Set(CacheKey.Default("key"), _entry, CancellationToken.None);
}
