using System;
using System.IO;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Networking.Management;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Verifies the native management HTTP contract.</summary>
[Immutable]
public sealed class NativeManagementEndpointTests
{
    /// <summary>GET and HEAD expose the same health metadata without a body for HEAD.</summary>
    [Test]
    public async Task HealthSupportsGetAndHead()
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        const string requestSuffix = " /health?probe=1 HTTP/1.1\r\nHost: localhost\r\n\r\n";
        var get = await ExchangeAsync(services, $"GET{requestSuffix}", IPAddress.Loopback);
        var head = await ExchangeAsync(services, $"HEAD{requestSuffix}", IPAddress.Loopback);

        _ = await Assert.That(get.StartsWith("HTTP/1.1 200 OK\r\n", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(get).IsEqualTo(head + "\"OK\"");
        _ = await Assert.That(head).Contains("Content-Length: 4\r\n", StringComparison.Ordinal);
    }

    /// <summary>Advertises the supported method or authentication challenge on the corresponding error.</summary>
    [Test]
    public async Task ManagementErrorsIncludeRequiredHeaders()
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        var method = await ExchangeAsync(services, "POST /health HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\nX", IPAddress.Loopback);
        var auth = await ExchangeAsync(services, "GET /health/ready/details HTTP/1.1\r\nHost: localhost\r\n\r\n", IPAddress.Parse("203.0.113.10"));

        _ = await Assert.That(method.StartsWith("HTTP/1.1 405 Method Not Allowed\r\n", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(method).Contains("\r\nAllow: GET, HEAD\r\n", StringComparison.Ordinal);
        _ = await Assert.That(auth.StartsWith("HTTP/1.1 401 Unauthorized\r\n", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(auth).Contains("\r\nWWW-Authenticate: Bearer realm=\"management\"\r\n", StringComparison.Ordinal);
    }

    /// <summary>The diagnostics key stays separate from bearer validation and loopback access.</summary>
    [Test]
    public async Task MonitoringKeyPreservesExistingAccess()
    {
        var path = Path.Join(Path.GetTempPath(), Path.GetRandomFileName());
        try
        {
            var credential = new string('a', 64);
            await File.WriteAllTextAsync(path, credential + "\r\n", CancellationToken.None);
            var key = MonitoringApiKey.Load(path);
            await using var services = new TestServiceCollection().BuildServiceProvider();
            var endpoint = new NativeManagementEndpoint(
                services,
                static (token, _) => ValueTask.FromResult(string.Equals(token, "valid-jwt", StringComparison.Ordinal)),
                NullLogger<NativeManagementEndpoint>.Instance,
                key);
            var remote = IPAddress.Parse("203.0.113.10");
            _ = await Assert.That(await endpoint.CanAccessDetailsAsync(remote, null, CancellationToken.None, credential)).IsTrue();
            _ = await Assert.That(await endpoint.CanAccessDetailsAsync(remote, null, CancellationToken.None, new string('b', 64))).IsFalse();
            _ = await Assert.That(await endpoint.CanAccessDetailsAsync(remote, credential, CancellationToken.None)).IsFalse();
            _ = await Assert.That(await endpoint.CanAccessDetailsAsync(remote, "valid-jwt", CancellationToken.None)).IsTrue();
            _ = await Assert.That(await endpoint.CanAccessDetailsAsync(IPAddress.IPv6Loopback, null, CancellationToken.None)).IsTrue();
            await File.WriteAllTextAsync(path, new string('b', 64), CancellationToken.None);
            var rotated = MonitoringApiKey.Load(path)!;
            _ = await Assert.That(rotated.Matches(credential)).IsFalse();
            _ = await Assert.That(key!.Matches(credential)).IsTrue();
            _ = await Assert.That(rotated.Matches(new string('b', 64))).IsTrue();
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>Configured malformed files fail without including secret material in diagnostics.</summary>
    /// <param name="contents">Malformed credential contents.</param>
    [Test]
    [Arguments("")]
    [Arguments("secret-do-not-log")]
    [Arguments("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa ")]
    [Arguments("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\n")]
    [Arguments("gggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggg")]
    public async Task MonitoringKeyRejectsMalformedFiles(string contents)
    {
        var path = Path.Join(Path.GetTempPath(), Path.GetRandomFileName());
        try
        {
            await File.WriteAllTextAsync(path, contents, CancellationToken.None);
            var rejected = false;
            try
            {
                _ = MonitoringApiKey.Load(path);
            }
            catch (InvalidOperationException exception)
            {
                rejected = exception.InnerException == null && !exception.Message.Contains(path, StringComparison.Ordinal);
            }

            _ = await Assert.That(rejected).IsTrue();
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>Malformed framing cannot consume the ticket; successful exchange returns one plaintext credential.</summary>
    [Test]
    public async Task PairingRejectsFramingAndReplays()
    {
        if (OperatingSystem.IsWindows())
            return;
        var path = Path.Join(Path.GetTempPath(), Path.GetRandomFileName());
        _ = Directory.CreateDirectory(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        try
        {
            var store = new PairingStore(path, "https://localhost:7443", TimeProvider.System);
            var ticket = store.Issue().Split('=')[1];
            await using var services = new TestServiceCollection().BuildServiceProvider();
            var prefix = $"POST /monitoring/pair HTTP/1.1\r\nHost: localhost\r\nAuthorization: Pair {ticket}\r\n";
            string[] invalidFraming =
            [
                "Content-Length: 0\r\nContent-Length: 0\r\n\r\n",
                "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n",
                "Content-Length: 1\r\n\r\nX",
                "Content-Length: 0\r\n\r\nX",
                $"Content-Length: 0\r\nAuthorization: Pair {ticket}\r\n\r\n",
                "\r\n",
            ];
            foreach (var framing in invalidFraming)
            {
                var malformed = await ExchangeAsync(services, prefix + framing, IPAddress.Loopback, pairing: store);
                _ = await Assert.That(malformed.StartsWith("HTTP/1.1 400", StringComparison.Ordinal)).IsTrue();
                _ = await Assert.That(store.List().Length).IsEqualTo(0);
            }

            var response = await ExchangeAsync(services, prefix + "Content-Length: 0\r\n\r\n", IPAddress.Loopback, pairing: store);
            _ = await Assert.That(response.StartsWith("HTTP/1.1 200", StringComparison.Ordinal)).IsTrue();
            _ = await Assert.That(response).Contains("Cache-Control: no-store", StringComparison.Ordinal);
            var key = response.Split("\r\n\r\n")[1];
            _ = await Assert.That(PairingStore.IsSecret(key)).IsTrue();
            _ = await Assert.That(store.Authenticate(key)).IsTrue();
            var replay = await ExchangeAsync(services, prefix + "Content-Length: 0\r\n\r\n", IPAddress.Loopback, pairing: store);
            _ = await Assert.That(replay.StartsWith("HTTP/1.1 401", StringComparison.Ordinal)).IsTrue();
        }
        finally
        {
            Directory.Delete(path, true);
        }
    }

    /// <summary>The readiness probe maps a failed check to 503 without affecting liveness.</summary>
    [Test]
    public async Task ReadyFailureKeepsLivenessHealthy()
    {
        var registrations = new TestServiceCollection();
        _ = registrations.AddSquirixFrameworkServices();
        _ = registrations.AddSingleton(new ReadinessCheck("not-ready", static _ => new TestReadinessCheck(static () => ReadinessResult.Unhealthy("blocked"))));
        await using var services = registrations.BuildServiceProvider();
        var ready = await ExchangeAsync(services, "GET /health/ready HTTP/1.1\r\nHost: localhost\r\n\r\n", IPAddress.Loopback);
        var live = await ExchangeAsync(services, "GET /health/live HTTP/1.1\r\nHost: localhost\r\n\r\n", IPAddress.Loopback);

        _ = await Assert.That(ready.StartsWith("HTTP/1.1 503 Service Unavailable\r\n", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(ready.EndsWith("\r\n\r\nUnhealthy", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(ready).Contains("Cache-Control: no-store, no-cache\r\n", StringComparison.Ordinal);
        _ = await Assert.That(live.StartsWith("HTTP/1.1 200 OK\r\n", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>A check that throws makes the node unhealthy even when another check is only degraded.</summary>
    [Test]
    public async Task ReadyReturns503WhenCheckThrows()
    {
        var registrations = new TestServiceCollection();
        _ = registrations.AddSquirixFrameworkServices();
        _ = registrations.AddSingleton(new ReadinessCheck("throwing", static _ => new TestReadinessCheck(static () => throw new InvalidOperationException("probe failed"))));
        _ = registrations.AddSingleton(new ReadinessCheck("degraded", static _ => new TestReadinessCheck(static () => ReadinessResult.Degraded("slow"))));
        await using var services = registrations.BuildServiceProvider();

        var ready = await ExchangeAsync(services, "GET /health/ready HTTP/1.1\r\nHost: localhost\r\n\r\n", IPAddress.Loopback);

        _ = await Assert.That(ready.StartsWith("HTTP/1.1 503 Service Unavailable\r\n", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(ready.EndsWith("\r\n\r\nUnhealthy", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>A degraded node still answers its readiness probe successfully.</summary>
    [Test]
    public async Task ReadyReturnsOkWithDegradedStatus()
    {
        var registrations = new TestServiceCollection();
        _ = registrations.AddSquirixFrameworkServices();
        _ = registrations.AddSingleton(new ReadinessCheck("degraded", static _ => new TestReadinessCheck(static () => ReadinessResult.Degraded("slow"))));
        _ = registrations.AddSingleton(new ReadinessCheck("healthy", static _ => new TestReadinessCheck(static () => ReadinessResult.Healthy("ready"))));
        await using var services = registrations.BuildServiceProvider();

        var ready = await ExchangeAsync(services, "GET /health/ready HTTP/1.1\r\nHost: localhost\r\n\r\n", IPAddress.Loopback);

        _ = await Assert.That(ready.StartsWith("HTTP/1.1 200 OK\r\n", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(ready.EndsWith("\r\n\r\nDegraded", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>Only the authenticated socket identity and one bearer header can grant protected access.</summary>
    /// <param name="headers">Additional request headers.</param>
    /// <param name="status">Expected status line suffix.</param>
    [Test]
    [Arguments("X-Forwarded-For: 127.0.0.1\r\n", "401 Unauthorized")]
    [Arguments("Authorization: Bearer token\r\nAuthorization: Bearer other\r\n", "400 Bad Request")]
    [Arguments("Authorization: ApiKey a\r\nAuthorization: Bearer b\r\n", "400 Bad Request")]
    [Arguments("Authorization: ApiKey a,b\r\n", "401 Unauthorized")]
    [Arguments("Transfer-Encoding: chunked\r\n", "400 Bad Request")]
    public async Task RejectsInvalidProtectedRequests(string headers, string status)
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        var request = $"GET /health/ready/details HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n";
        var response = await ExchangeAsync(services, request, IPAddress.Parse("203.0.113.10"));
        _ = await Assert.That(response.StartsWith($"HTTP/1.1 {status}\r\n", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>The server closes requests with headers exceeding its allocation bound.</summary>
    [Test]
    public async Task RejectsOversizedHeaders()
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        var request = $"GET /health HTTP/1.1\r\nHost: localhost\r\nTest: {new string('a', 16 * 1024)}\r\n\r\n";
        var response = await ExchangeAsync(services, request, IPAddress.Loopback);
        _ = await Assert.That(response.StartsWith("HTTP/1.1 431 Request Header Fields Too Large\r\n", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>Checks the authority field required for HTTP/1.1 requests.</summary>
    /// <param name="caseId">The authority test case.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    public async Task ValidatesManagementHost(int caseId)
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        var (headers, status) = caseId switch
        {
            0 => ("HTTP/1.1", "400 Bad Request"),
            1 => ("HTTP/1.1\r\nHost: localhost\r\nHOST: localhost", "400 Bad Request"),
            2 => ("HTTP/1.1\r\nHost: bad host", "400 Bad Request"),
            3 => ("HTTP/1.0", "200 OK"),
            _ => ("HTTP/1.1\r\nHost: [::1]:5002", "200 OK"),
        };

        var response = await ExchangeAsync(services, $"GET /health {headers}\r\n\r\n", IPAddress.Loopback, 1);
        _ = await Assert.That(response.StartsWith($"HTTP/1.1 {status}\r\n", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>Duplicate replay positions are rejected during HTTP framing.</summary>
    [Test]
    public async Task RejectsDuplicateEventPositions()
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        const string request = "GET /cluster/v1/events HTTP/1.1\r\nHost: localhost\r\nLast-Event-ID: a\r\nlast-event-id: b\r\n\r\n";
        var response = await ExchangeAsync(services, request, IPAddress.Loopback, 1);
        _ = await Assert.That(response.StartsWith("HTTP/1.1 400 Bad Request\r\n", StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>Cluster routes are opt-in and accept no request body.</summary>
    /// <param name="headers">Extra request fields.</param>
    /// <param name="status">Expected status line.</param>
    [Test]
    [Arguments("", "404 Not Found")]
    [Arguments("Authorization: ApiKey monitor\r\n", "404 Not Found")]
    [Arguments("Content-Length: 1\r\n", "400 Bad Request")]
    [Arguments("Content-Length: 0\r\nContent-Length: 0\r\n", "400 Bad Request")]
    [Arguments("Transfer-Encoding: chunked\r\n", "400 Bad Request")]
    [Arguments("Authorization: Bearer a\r\nAuthorization: Bearer b\r\n", "400 Bad Request")]
    public async Task ValidatesClusterRequests(string headers, string status)
    {
        await using var services = new TestServiceCollection().BuildServiceProvider();
        var request = $"GET /cluster/v1/nodes HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n";
        var response = await ExchangeAsync(services, request, IPAddress.Loopback);
        _ = await Assert.That(response.StartsWith($"HTTP/1.1 {status}\r\n", StringComparison.Ordinal)).IsTrue();
    }

    private static async Task<string> ExchangeAsync(IServiceProvider services, string request, IPAddress address, int fragmentSize = int.MaxValue, PairingStore? pairing = null)
    {
        var endpoint = new NativeManagementEndpoint(services, static (_, _) => ValueTask.FromResult(false), NullLogger<NativeManagementEndpoint>.Instance, pairing: pairing);
        var bytes = Encoding.ASCII.GetBytes(request);
        var stream = new FragmentedStream(fragmentSize);
        await using var lifetime = stream.ConfigureAwait(false);
        await stream.WriteAsync(bytes, CancellationToken.None).ConfigureAwait(false);
        stream.Position = 0;

        await endpoint.ServeAsync(stream, new IPEndPoint(address, 3000), CancellationToken.None, CancellationToken.None).ConfigureAwait(false);
        var responseOffset = Math.Min(bytes.Length, 16 * 1024);
        return Encoding.ASCII.GetString(stream.GetBuffer(), responseOffset, int.CreateChecked(stream.Position) - responseOffset);
    }

    private sealed class FragmentedStream : MemoryStream
    {
        private readonly int _fragmentSize;

        internal FragmentedStream(int fragmentSize)
        {
            _fragmentSize = fragmentSize;
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            base.ReadAsync(buffer[..Math.Min(buffer.Length, _fragmentSize)], cancellationToken);
    }

    private sealed class TestReadinessCheck : IReadinessCheck
    {
        private readonly Func<ReadinessResult> _check;

        internal TestReadinessCheck(Func<ReadinessResult> check)
        {
            _check = check;
        }

        public Task<ReadinessResult> CheckHealthAsync(CancellationToken cancellationToken) => Task.FromResult(_check());
    }
}
