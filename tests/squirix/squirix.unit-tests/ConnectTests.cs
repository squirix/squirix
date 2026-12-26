using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Client;
using Squirix.TestKit;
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

    /// <summary>Ambiguous routing mode must not silently change the deployment mode.</summary>
    /// <param name="setting">Invalid or conflicting JSON settings.</param>
    [Test]
    [Arguments("\"ClusterRoutingEnabled\":\"true\"")]
    [Arguments("\"ClusterRoutingEnabled\":null")]
    [Arguments("\"ClusterRoutingEnabled\":false,\"clusterRoutingEnabled\":true")]
    public void RejectsInvalidRoutingMode(string setting)
    {
        using var json = SettingsWith(setting);
        _ = ExceptionAssert.For<InvalidOperationException>().Throws(json.RootElement, static root => _ = AppSettings.Read(root));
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

    /// <summary>Settings preserve explicit routing mode regardless of endpoint count.</summary>
    /// <param name="enabled">The requested discovery mode.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SettingsHonorClusterRouting(bool enabled)
    {
        var flag = enabled ? "true" : "false";
        using var json = SettingsWith("\"clusterRoutingEnabled\":" + flag);
        var options = AppSettings.Read(json.RootElement);
        _ = await Assert.That(options.ClusterRoutingEnabled).IsEqualTo(enabled);
        _ = await Assert.That(options.Endpoints.Count).IsEqualTo(1);
    }

    /// <summary>Verifies client endpoint order and ignores settings for the server.</summary>
    [Test]
    public async Task SettingsReadClientEndpoints()
    {
        using var json = JsonDocument.Parse("""{"Squirix":{"Cluster":{"Uri":"https://node:5001"},"Client":{"Endpoints":["https://first:5001","https://second:5001"]}}}""");

        var options = AppSettings.Read(json.RootElement);

        _ = await Assert.That(options.ClusterRoutingEnabled).IsFalse();
        _ = await Assert.That(options.Endpoints.Count).IsEqualTo(2);
        _ = await Assert.That(options.Endpoints[0].Host).IsEqualTo("first");
        _ = await Assert.That(options.Endpoints[1].Host).IsEqualTo("second");
    }

    private static JsonDocument SettingsWith(string setting) => JsonDocument.Parse("{\"Squirix\":{\"Client\":{\"Endpoints\":[\"https://seed:5001\"]," + setting + "}}}");
}
