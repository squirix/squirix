using System;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Squirix.Client;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Core.Interfaces;

namespace Squirix.E2ETests.Fixtures;

/// <summary>Shared two-node cluster and SDK clients for one public API test class.</summary>
[UsedImplicitly]
public sealed class TwoNodeFixture : IAsyncInitializer, IAsyncDisposable
{
    private ISquirixClient? _clientA;
    private ISquirixClient? _clientB;
    private HostedCluster? _cluster;

    /// <summary>Gets the shared object-typed named caches for both nodes.</summary>
    /// <exception cref="InvalidOperationException">Thrown when the fixture is not initialized.</exception>
    public TwoNodeNamedCaches<object?> NamedCaches
    {
        get => field ?? ThrowFixtureNotInitialized();
        private set;
    }

    /// <summary>Creates typed named-cache facades backed by the shared cluster clients.</summary>
    /// <typeparam name="T">Cached value type.</typeparam>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="cacheName">The cache name to open on both nodes.</param>
    /// <returns>Named caches for both nodes.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the fixture is not initialized.</exception>
    public ValueTask<TwoNodeNamedCaches<T>> CreateNamedCachesAsync<T>(CancellationToken cancellationToken, string cacheName = "orders")
    {
        var initialized = _cluster != null && _clientA != null && _clientB != null;
        return initialized
            ? TwoNodeNamedCaches<T>.CreateAsync(_cluster!, _clientA!, _clientB!, cancellationToken, cacheName)
            : throw new InvalidOperationException("Fixture is not initialized.");
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_cluster != null)
            await _cluster.DisposeAsync();
    }

    /// <inheritdoc />
    public async Task InitializeAsync()
    {
        // IAsyncInitializer has no test context to link to, so startup uses its own budget; it also covers the wait
        // for a free slot of the concurrent startup limit, so it is generous.
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(120));
        _cluster = await HostedCluster.StartTwoNodeAsync(nameof(TwoNodeFixture), cancellationToken: cts.Token);
        _clientA = await _cluster.ConnectClientAsync("nodeA", cts.Token);
        _clientB = await _cluster.ConnectClientAsync("nodeB", cts.Token);
        NamedCaches = await TwoNodeNamedCaches<object?>.CreateAsync(_cluster, _clientA, _clientB, cts.Token);
    }

    /// <summary>Gets a typed orders cache backed by the shared node A client.</summary>
    /// <typeparam name="T">Cached value type.</typeparam>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The cache facade.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the fixture is not initialized.</exception>
    internal ValueTask<ICache<T>> GetCacheAAsync<T>(CancellationToken cancellationToken) => _clientA is { } client
        ? client.GetCacheAsync<T>("orders", cancellationToken)
        : throw new InvalidOperationException("Fixture is not initialized.");

    private static TwoNodeNamedCaches<object?> ThrowFixtureNotInitialized() => throw new InvalidOperationException("Fixture is not initialized.");
}
