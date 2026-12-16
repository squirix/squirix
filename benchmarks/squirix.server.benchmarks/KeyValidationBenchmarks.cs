using System;
using System.Text;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Node.Endpoint;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>Cost of validating a cache key and of resolving the routed cache API for an inbound request by cache name.</summary>
[MemoryDiagnoser]
[ShortRunJob]
public class KeyValidationBenchmarks
{
    private const string CacheName = "orders-cache";
    private const int ValidationsPerInvoke = 16;
    private string _key = string.Empty;
    private ReadOnlyMemory<byte> _asciiKey;
    private ReadOnlyMemory<byte> _multibyteKey;
    private InboundEndpointCacheOperations<StoredValue>? _operations;

    /// <summary>Gets or sets the key length in characters.</summary>
    [Params(14, 16, 128, 1024)]
    public int KeyLength { get; set; }

    /// <summary>Prepares the key and warms the cache API for <see cref="CacheName" />.</summary>
    [GlobalSetup]
    public void Setup()
    {
        _key = new string('k', KeyLength);
        _asciiKey = Encoding.UTF8.GetBytes(_key);
        _multibyteKey = Encoding.UTF8.GetBytes(new string('中', KeyLength));
        var physical = new NodeCache<StoredValue>(TimeProvider.System, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        _operations = new InboundEndpointCacheOperations<StoredValue>(new ClientCache<StoredValue>(physical, physical));
        _ = _operations.ForCache(CacheName);
    }

    /// <summary>Amortizes the harness overhead of validating short keys.</summary>
    /// <returns>Whether every validation succeeded.</returns>
    [Benchmark(OperationsPerInvoke = ValidationsPerInvoke)]
    public bool ValidateKey()
    {
        var valid = true;
        for (var index = 0; index < ValidationsPerInvoke; index++)
            valid &= CacheKeyValidator.TryValidate(_key, out _);

        return valid;
    }

    /// <summary>Prepares an ASCII key from its UTF-8 representation.</summary>
    /// <returns>Whether the key is valid.</returns>
    [Benchmark]
    public bool PrepareAsciiKey() => CacheKeyValidator.TryPrepareUtf8(CacheName, _asciiKey, out _);

    /// <summary>Prepares a key with three UTF-8 bytes per character.</summary>
    /// <returns>Whether the key is valid.</returns>
    [Benchmark]
    public bool PrepareMultibyteKey() => CacheKeyValidator.TryPrepareUtf8(CacheName, _multibyteKey, out _);

    /// <summary>Resolves the cache API for a name that was resolved before.</summary>
    /// <returns>The routed cache API.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark was not initialized.</exception>
    [Benchmark]
    public object ForCacheRepeatedName() => ThrowHelper.Required(_operations, "Benchmark was not initialized.").ForCache(CacheName);
}
