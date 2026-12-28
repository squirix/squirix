using System;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Squirix.Client;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Core.Interfaces;

namespace Squirix.E2ETests.Fixtures;

/// <summary>Shared single-node cluster and SDK client for one public API test class.</summary>
[UsedImplicitly]
public sealed class SingleNodeFixture : IAsyncInitializer, IAsyncDisposable
{
    private HostedCluster? _cluster;

    /// <summary>Gets the connected SDK client for the shared cluster node.</summary>
    /// <exception cref="InvalidOperationException">Thrown when the fixture is not initialized.</exception>
    public ISquirixClient Client
    {
        get => field ?? ThrowFixtureNotInitialized();
        private set;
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
        _cluster = await HostedCluster.StartSingleNodeAsync(nameof(SingleNodeFixture), cancellationToken: cts.Token);
        Client = await _cluster.ConnectClientAsync(cancellationToken: cts.Token);
    }

    private static ISquirixClient ThrowFixtureNotInitialized() => throw new InvalidOperationException("Fixture is not initialized.");
}
