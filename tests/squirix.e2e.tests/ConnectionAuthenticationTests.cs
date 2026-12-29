using System;
using System.IdentityModel.Tokens.Jwt;
using System.Security.Claims;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.IdentityModel.Tokens;
using Squirix.Client;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests;

/// <summary>Exercises physical transport authentication and renewal through the SDK.</summary>
public sealed class ConnectionAuthenticationTests
{
    /// <summary>Renews a gracefully closed connection while preserving its already admitted operation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CloseRenewsAndDrainsAdmittedRequest(CancellationToken cancellationToken)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var probe = new ExpiryProbe();
        var providerCalls = 0;
        await using var cluster = await HostedCluster.StartSingleNodeAsync(
            nameof(CloseRenewsAndDrainsAdmittedRequest),
            TestNodeSecurityOptions.FromJwtCredentials(credentials),
            timeProvider: TimeProvider.System,
            configure: (nodeId, services) =>
            {
                ArgumentException.ThrowIfNullOrEmpty(nodeId);
                TestConnectionAuthHooks.Add(services, probe.CaptureConnection, probe.AuthorizeAsync);
            },
            cancellationToken: cancellationToken);
        var tlsOptions = LoopbackHttp.CreateTlsOptions();
        var options = new SquirixClientOptions
        {
            BearerTokenProvider = token =>
            {
                token.ThrowIfCancellationRequested();
                _ = Interlocked.Increment(ref providerCalls);
                return ValueTask.FromResult(CreateToken(credentials, TimeSpan.FromMinutes(5)));
            },
        };
        options.Endpoints.Add(cluster.GetUri("nodeA"));
        await using var client = await SquirixClient.ConnectAsync(options, tlsOptions, cancellationToken);
        var cache = await client.GetCacheAsync<string>("default", cancellationToken);
        for (var i = 0; i < 8; i++)
            _ = await cache.GetValueAsync("warm", cancellationToken);
        _ = await Assert.That(Volatile.Read(ref providerCalls)).IsEqualTo(1);

        probe.Arm();
        var admitted = cache.GetValueAsync("admitted", cancellationToken);
        try
        {
            await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
            var lifetime = await probe.Connection.Task.WaitAsync(TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
            lifetime();
            _ = await Assert.That(admitted.IsCompleted).IsFalse();
        }
        finally
        {
            _ = probe.Release.TrySetResult();
        }

        var response = await admitted.WaitAsync(TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(response.Found).IsFalse();
        await cache.WaitUntilValueAsync(
            async (current, token) =>
            {
                var renewed = await current.GetValueAsync("renewed", token);
                _ = await Assert.That(renewed.Found).IsFalse();
                return Volatile.Read(ref providerCalls) >= 2;
            },
            cancellationToken);
        _ = await Assert.That(Volatile.Read(ref providerCalls)).IsEqualTo(2);
    }

    /// <summary>Retains an authenticated primary when a secondary rejects the bootstrap credential.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DeniedSecondaryKeepsWorkingPrimary(CancellationToken cancellationToken)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var wrongKey = TestJwtHelper.CreateRandomCredentials(credentials.Issuer, credentials.Audience);
        await using var primary = await HostedCluster.StartSingleNodeAsync(
            nameof(DeniedSecondaryKeepsWorkingPrimary),
            TestNodeSecurityOptions.FromJwtCredentials(credentials),
            timeProvider: TimeProvider.System,
            cancellationToken: cancellationToken);
        await using var secondary = await HostedCluster.StartSingleNodeAsync(
            nameof(DeniedSecondaryKeepsWorkingPrimary) + "Secondary",
            TestNodeSecurityOptions.FromJwtCredentials(wrongKey),
            timeProvider: TimeProvider.System,
            cancellationToken: cancellationToken);
        var tlsOptions = LoopbackHttp.CreateTlsOptions();
        var token = TestJwtHelper.CreateBearerToken(credentials);
        var options = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(token) };
        options.Endpoints.Add(primary.GetUri("nodeA"));
        options.Endpoints.Add(secondary.GetUri("nodeA"));

        await using var client = await SquirixClient.ConnectAsync(options, tlsOptions, cancellationToken);
        var cache = await client.GetCacheAsync<string>("default", cancellationToken);
        await cache.SetAsync("key", "primary-value", cancellationToken: cancellationToken);
        var result = await cache.GetValueAsync("key", cancellationToken);
        _ = await Assert.That(result.Value).IsEqualTo("primary-value");
    }

    /// <summary>Maps a real handshake denial to a terminal SDK authentication failure without retries or bootstrap failover.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task InvalidCredentialIsNotRetried(CancellationToken cancellationToken)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var wrongKey = TestJwtHelper.CreateRandomCredentials(credentials.Issuer, credentials.Audience);
        var invalidToken = TestJwtHelper.CreateBearerToken(wrongKey);
        var providerCalls = 0;
        var secondaryProbe = new SecondaryProbe();
        await using var cluster = await HostedCluster.StartSingleNodeAsync(
            nameof(InvalidCredentialIsNotRetried),
            TestNodeSecurityOptions.FromJwtCredentials(credentials),
            timeProvider: TimeProvider.System,
            cancellationToken: cancellationToken);
        await using var secondary = await HostedCluster.StartSingleNodeAsync(
            nameof(InvalidCredentialIsNotRetried) + "Secondary",
            TestNodeSecurityOptions.FromJwtCredentials(wrongKey),
            timeProvider: TimeProvider.System,
            configure: (nodeId, services) =>
            {
                ArgumentException.ThrowIfNullOrEmpty(nodeId);
                TestConnectionAuthHooks.Add(services, secondaryProbe.RecordHandshake);
            },
            cancellationToken: cancellationToken);
        var tlsOptions = LoopbackHttp.CreateTlsOptions();
        var options = new SquirixClientOptions
        {
            BearerTokenProvider = token =>
            {
                token.ThrowIfCancellationRequested();
                _ = Interlocked.Increment(ref providerCalls);
                return ValueTask.FromResult(invalidToken);
            },
        };
        options.Endpoints.Add(cluster.GetUri("nodeA"));
        options.Endpoints.Add(secondary.GetUri("nodeA"));
        var exception = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException, ISquirixClient>(
            SquirixClient.ConnectAsync(options, tlsOptions, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(exception.StatusCode).IsEqualTo(CacheTransportStatusCode.Unauthenticated);
        _ = await Assert.That(Volatile.Read(ref providerCalls)).IsEqualTo(1);
        _ = await Assert.That(secondaryProbe.Handshakes).IsEqualTo(0);

        var controlTls = LoopbackHttp.CreateTlsOptions();
        var controlOptions = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(invalidToken) };
        controlOptions.Endpoints.Add(secondary.GetUri("nodeA"));
        await using var controlClient = await SquirixClient.ConnectAsync(controlOptions, controlTls, cancellationToken);
        var controlCache = await controlClient.GetCacheAsync<string>("default", cancellationToken);
        _ = await Assert.That((await controlCache.GetValueAsync("denied", cancellationToken)).Found).IsFalse();
        await controlCache.SetAsync("control", "accepted", cancellationToken: cancellationToken);
        _ = await Assert.That((await controlCache.GetValueAsync("control", cancellationToken)).Value).IsEqualTo("accepted");
        _ = await Assert.That(secondaryProbe.Handshakes).IsEqualTo(1);
        _ = await Assert.That(Volatile.Read(ref providerCalls)).IsEqualTo(1);
    }

    /// <summary>Proves that cache access alone cannot dispatch cluster reads or changes.</summary>
    /// <param name="role">The role issued for this connection.</param>
    /// <param name="enabled">Whether remote management was explicitly enabled.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments("cache", true)]
    [Arguments("squirix.cluster.read", true)]
    [Arguments("squirix.cluster.manage", true)]
    [Arguments("squirix.cluster.manage", false)]
    public async Task ClusterRolesAreCheckedBeforeDispatch(string role, bool enabled, CancellationToken token)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials();
        var security = new TestNodeSecurityOptions
        {
            JwtSigningKey = credentials.Base64SigningKey,
            JwtIssuer = credentials.Issuer,
            JwtAudience = credentials.Audience,
            ClusterManagement = enabled,
        };
        await using var host = await HostedCluster.StartSingleNodeAsync(
            nameof(ClusterRolesAreCheckedBeforeDispatch),
            security,
            timeProvider: TimeProvider.System,
            cancellationToken: token);
        var options = new SquirixClientOptions
        {
            BearerTokenProvider = _ => ValueTask.FromResult(CreateToken(credentials, TimeSpan.FromMinutes(5), role)),
        };
        options.Endpoints.Add(host.GetUri("nodeA"));
        await using var client = await SquirixClient.ConnectAsync(options, LoopbackHttp.CreateTlsOptions(), token);
        var cache = await client.GetCacheAsync<string>("default", token);
        _ = await cache.GetValueAsync("probe", token);
        var read = client.Cluster.GetTopologyAsync(cancellationToken: token);
        if (enabled && !string.Equals(role, "cache", StringComparison.Ordinal))
            _ = await Assert.That((await read).Status).IsEqualTo(Clustering.ReadStatus.DynamicClusterDisabled);
        else
            await AssertDeniedAsync(read, token);

        var request = new Clustering.RemoveNodeRequest { ClusterId = Guid.NewGuid(), NodeId = "n", Incarnation = Guid.NewGuid() };
        var command = client.Cluster.RemoveNodeAsync(request, token);
        if (enabled && string.Equals(role, "squirix.cluster.manage", StringComparison.Ordinal))
            _ = await Assert.That((await command).Code).IsEqualTo(Clustering.CommandCode.DynamicClusterDisabled);
        else
            await AssertDeniedAsync(command, token);

        _ = await cache.GetValueAsync("after", token);
    }

    internal static string CreateToken(TestJwtCredentials credentials, TimeSpan lifetime, string? role = null)
    {
        var now = DateTime.UtcNow;
        var token = new JwtSecurityToken(
            credentials.Issuer,
            credentials.Audience,
            role == null ? null : [new Claim("sub", "operator"), new Claim("roles", role)],
            now.AddMinutes(-1),
            now.Add(lifetime),
            new SigningCredentials(new SymmetricSecurityKey(credentials.GetSigningKey()), SecurityAlgorithms.HmacSha256));
        return new JwtSecurityTokenHandler().WriteToken(token);
    }

    private static async Task AssertDeniedAsync<T>(Task<T> call, CancellationToken token)
    {
        var failure = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException, T>(new ValueTask<T>(call), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(CacheTransportStatusCode.PermissionDenied);
    }

    private sealed class ExpiryProbe
    {
        private int _armed;

        internal TaskCompletionSource<Action> Connection { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void Arm() => Volatile.Write(ref _armed, 1);

        internal Task AuthorizeAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _armed, 0) == 0)
                return Task.CompletedTask;

            _ = Entered.TrySetResult();
            return Release.Task.WaitAsync(cancellationToken);
        }

        internal void CaptureConnection(Action requestClose) => _ = Connection.TrySetResult(requestClose);
    }

    private sealed class SecondaryProbe
    {
        private int _handshakes;

        internal int Handshakes => Volatile.Read(ref _handshakes);

        internal void RecordHandshake(Action requestClose)
        {
            ArgumentNullException.ThrowIfNull(requestClose);
            _ = Interlocked.Increment(ref _handshakes);
        }
    }
}
