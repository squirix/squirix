using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Client;
using Squirix.Internal.Cluster.Transport;
using Squirix.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Covers the public remote-only client factory surface.</summary>
[Immutable]
public sealed class ConnectTests
{
    /// <summary>Verifies explicit remote mode requires at least one endpoint.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConnectAsyncOptionsRejectNoEndpoints(CancellationToken cancellationToken)
    {
        var ex = await AsyncAssert.ThrowsAsync<InvalidOperationException, ISquirixClient>(
            SquirixClient.ConnectAsync(static _ => { }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(ex.Message).Contains("endpoint", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Verifies the Uri overload rejects plaintext HTTP endpoints.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConnectAsyncRejectsPlaintextHttpEndpoint(CancellationToken cancellationToken)
    {
        var ex = await AsyncAssert.ThrowsAsync<ArgumentException, ISquirixClient>(
            SquirixClient.ConnectAsync(new Uri("http://127.0.0.1:1"), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(ex.Message).Contains("HTTPS", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Verifies plaintext HTTP endpoints are rejected during bootstrap configuration.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OptionsRejectPlaintextHttpEndpoint(CancellationToken cancellationToken)
    {
        var ex = await AsyncAssert.ThrowsAsync<ArgumentException, ISquirixClient>(
            SquirixClient.ConnectAsync(static options => options.Endpoints.Add(new Uri("http://127.0.0.1:1")), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(ex.Message).Contains("HTTPS", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Verifies relative endpoints are rejected as non-absolute server URIs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OptionsRejectRelativeEndpoint(CancellationToken cancellationToken)
    {
        var ex = await AsyncAssert.ThrowsAsync<ArgumentException, ISquirixClient>(
            SquirixClient.ConnectAsync(static options => options.Endpoints.Add(new Uri("not-absolute", UriKind.Relative)), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(ex.Message).Contains("absolute Squirix server URI", StringComparison.Ordinal);
    }

    /// <summary>Both settings entry points honor cancellation before reading the file or invoking overrides.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task SettingsCancellationPrecedesBootstrap(CancellationToken token)
    {
        var cancelled = new CancellationToken(true);
        _ = await AsyncAssert.ThrowsAsync<OperationCanceledException, ISquirixClient>(SquirixClient.ConnectAsync(cancelled), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await AsyncAssert.ThrowsAsync<OperationCanceledException, ISquirixClient>(
            SquirixClient.ConnectFromSettingsAsync(static _ => throw new InvalidOperationException(), cancelled),
            TimeSpan.FromSeconds(2),
            TimeProvider.System,
            token);
    }

    /// <summary>Only a completed handshake binds the session. Reconnects cannot change its cluster or mode.</summary>
    [Test]
    public async Task ReconnectRequiresSameCluster()
    {
        var identity = new SessionIdentity();
        var first = new Guid(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        var second = new Guid(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        identity.Validate(first, false);
        identity.Validate(second, true);
        identity.Validate(second, false);
        _ = await Assert.That(identity.IsCluster).IsTrue();
        var mismatch = ExceptionAssert.For<SquirixTransportException>().Throws((identity, first), static state => state.identity.Validate(state.first, false));
        _ = await Assert.That(mismatch.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
        _ = ExceptionAssert.For<SquirixTransportException>().Throws(identity, static session => session.Validate(Guid.Empty, true));
        identity.Validate(second, true);
    }

    /// <summary>Verifies client endpoint order and ignores settings for the server.</summary>
    [Test]
    public async Task SettingsReadClientEndpoints()
    {
        using var json = JsonDocument.Parse("""{"Squirix":{"Cluster":{"Uri":"https://node:5001"},"Client":{"Endpoints":["https://first:5001","https://second:5001"]}}}""");

        var options = AppSettings.Read(json.RootElement);

        _ = await Assert.That(options.Endpoints.Count).IsEqualTo(2);
        _ = await Assert.That(options.Endpoints[0].Host).IsEqualTo("first");
        _ = await Assert.That(options.Endpoints[1].Host).IsEqualTo("second");
    }
}
