using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IdentityModel.Tokens.Jwt;
using System.IO;
using System.Net.Http;
using System.Net.Security;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.IdentityModel.Tokens;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Networking;
using TUnit.Core;

namespace Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

/// <summary>Runs the built server host as a child process with isolated settings and no server-library access.</summary>
internal sealed class ServerProcess : IAsyncDisposable
{
    private readonly TempDirectory _directory;
    private readonly Task<string> _errors;
    private readonly SocketsHttpHandler _handler;
    private readonly ProcessPortReservation _management;
    private readonly Task<string> _output;
    private readonly ProcessPortReservation? _ownedPort;
    private readonly Process _process;
    private bool _reportOutputOnDispose;

    private ServerProcess(
        Process process,
        TempDirectory directory,
        ProcessPortReservation port,
        bool ownsPort,
        ProcessPortReservation management,
        string? bearerToken,
        SslClientAuthenticationOptions? tls)
    {
        _process = process;
        _directory = directory;
        _ownedPort = ownsPort ? port : null;
        _management = management;
        Uri = port.Uri;
        BearerToken = bearerToken;
        _handler = new SocketsHttpHandler { UseProxy = false };
        if (tls != null)
            _handler.SslOptions = tls;
        HttpClient = new HttpClient(_handler, false) { BaseAddress = management.Uri };
        _output = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
        _errors = process.StandardError.ReadToEndAsync(CancellationToken.None);
    }

    /// <summary>Gets the token accepted by the authenticated node, or null when authentication is disabled.</summary>
    internal string? BearerToken { get; }

    /// <summary>Gets an HTTP client for external health and metrics requests.</summary>
    internal HttpClient HttpClient { get; }

    internal int Id => _process.Id;

    internal Uri ManagementUri => _management.Uri;

    /// <summary>Gets the node's external HTTPS endpoint.</summary>
    internal Uri Uri { get; }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            try
            {
                await StopAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (timeout.IsCancellationRequested)
            {
                // The child was killed before the wait; retain its reservation until termination is confirmed.
                await _process.WaitForExitAsync(CancellationToken.None).ConfigureAwait(false);
            }

            _ownedPort?.Dispose();
            _management.Dispose();
            _ = await _output.ConfigureAwait(false);
            _ = await _errors.ConfigureAwait(false);
            if (_reportOutputOnDispose)
            {
                await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"Child {Uri} pid={Id} {await ReadOutputTailAsync().ConfigureAwait(false)}".AsMemory(), CancellationToken.None)
                             .ConfigureAwait(false);
            }
        }
        finally
        {
            _process.Dispose();
            HttpClient.Dispose();
            _handler.Dispose();
            _directory.Dispose();
        }
    }

    internal static string FindHostPath()
    {
        if (Environment.GetEnvironmentVariable("SQUIRIX_TEST_SERVER_HOST") is { } published)
            return File.Exists(published) ? published : throw new FileNotFoundException("The published server host was not found.", published);

        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory != null && !File.Exists(Path.Join(directory.FullName, "squirix.slnx")))
            directory = directory.Parent;

        if (directory == null)
            throw new InvalidOperationException("The repository root was not found.");

        var configuration = AppContext.BaseDirectory.Contains($"{Path.DirectorySeparatorChar}Release{Path.DirectorySeparatorChar}", StringComparison.Ordinal) ? "Release" : "Debug";
        var path = Path.Join(directory.FullName, "src", "squirix.server.host", "bin", configuration, PathKit.GetTargetFrameworkDirectory(), "Squirix.Server.Host.dll");
        return File.Exists(path) ? path : throw new FileNotFoundException("Build the server host before running process tests.", path);
    }

    /// <summary>Starts the built host and waits for its public readiness endpoint.</summary>
    /// <param name="authenticated">Whether JWT authentication is enabled for this node.</param>
    /// <param name="cancellationToken">Cancellation token for startup.</param>
    /// <param name="configure">Optional child-process configuration applied before startup.</param>
    /// <param name="clientPort">Optional caller-owned port retained across starts. The caller must keep it reserved until the last process exits.</param>
    /// <param name="tls">TLS trust settings for the management endpoint, when the fixture assigns its own certificate.</param>
    /// <param name="waitForReady">Whether to wait for readiness rather than process liveness.</param>
    /// <param name="hostPath">Optional released host assembly for a cross-version check.</param>
    /// <returns>The running process, owned by the caller.</returns>
    /// <exception cref="TimeoutException">The process did not become ready within the startup budget.</exception>
    internal static async Task<ServerProcess> StartAsync(
        bool authenticated,
        CancellationToken cancellationToken,
        Func<ProcessStartInfo, CancellationToken, Task>? configure = null,
        ProcessPortReservation? clientPort = null,
        SslClientAuthenticationOptions? tls = null,
        bool waitForReady = true,
        string? hostPath = null)
    {
        hostPath ??= FindHostPath();

        // A dynamic node reuses its advertised endpoint across restarts, including failed starts.
        var port = clientPort ?? ProcessPortReservation.Reserve();
        TempDirectory? directory = null;
        ProcessPortReservation? management = null;
        Process? process = null;
        ServerProcess? server = null;
        try
        {
            directory = TempDirectory.CreateShortPath();
            var uri = port.Uri;
            var settingsPath = Path.Join(directory, "appsettings.json");
            var settings = $$$$"""{"Squirix":{"Cluster":{"ClusterId":"process-smoke","NodeId":"node-a","Uri":"{{{{uri}}}}","PersistenceEnabled":false}}}""";
            await File.WriteAllTextAsync(settingsPath, settings, cancellationToken).ConfigureAwait(false);
            management = ProcessPortReservation.Reserve();
            var start = CreateStartInfo(hostPath, directory, settingsPath);
            start.Environment["SQUIRIX_MANAGEMENT_URI"] = management.Uri.AbsoluteUri;
            if (configure != null)
                await configure(start, cancellationToken).ConfigureAwait(false);
            var clustered = ServerStartupProbe.ConfigureDiagnostics(start);
            var bearerToken = authenticated ? ConfigureAuthentication(start) : null;
            port.ReleaseForStart();
            management.ReleaseForStart();
            process = ProcessPortReservation.StartChild(start) ?? ThrowStartFailed();
            server = new ServerProcess(process, directory, port, clientPort == null, management, bearerToken, tls);
            await server.WaitForHealthAsync(waitForReady, clustered, cancellationToken).ConfigureAwait(false);
            return server;
        }
        catch (Exception error)
        {
            if (server != null)
            {
                await server.DisposeAsync().ConfigureAwait(false);
                if (error is TimeoutException)
                    throw new TimeoutException(error.Message + await server.ReadOutputTailAsync().ConfigureAwait(false), error);
            }
            else
            {
                await DisposeFailedStartAsync(process).ConfigureAwait(false);
                management?.Dispose();
                if (clientPort == null)
                    port.Dispose();
                directory?.Dispose();
            }

            throw;
        }
    }

    internal string CaptureFailure()
    {
        _reportOutputOnDispose = true;
        return _process.HasExited ? $"pid={Id} exitCode={_process.ExitCode}" : $"pid={Id} running";
    }

    /// <summary>Gets all captured standard output after the process has stopped.</summary>
    /// <returns>The captured output.</returns>
    internal Task<string> ReadOutputAsync() => _output;

    internal async Task<string> ReadOutputTailAsync(bool full = false)
    {
        var stdout = await _output.ConfigureAwait(false);
        var stderr = await _errors.ConfigureAwait(false);
        return full
            ? $"{Environment.NewLine}Child stdout:{Environment.NewLine}{stdout}{Environment.NewLine}Child stderr:{Environment.NewLine}{stderr}"
            : $"{Environment.NewLine}Child stdout tail:{Environment.NewLine}{Tail(stdout)}{Environment.NewLine}Child stderr tail:{Environment.NewLine}{Tail(stderr)}";
    }

    internal Task RequestClockSampleAsync(CancellationToken token) => _process.StandardInput.WriteAsync("C".AsMemory(), token);

    /// <summary>Terminates the child process and waits for the port to close.</summary>
    /// <param name="cancellationToken">Cancellation for the exit wait.</param>
    /// <returns>A task that completes after process exit.</returns>
    internal Task StopAsync(CancellationToken cancellationToken)
    {
        if (!_process.HasExited)
            _process.Kill(true);

        return _process.WaitForExitAsync(cancellationToken);
    }

    private static string ConfigureAuthentication(ProcessStartInfo start)
    {
        const string issuer = "https://process-smoke.squirix.test";
        const string audience = "process-smoke";
        var key = RandomNumberGenerator.GetBytes(32);
        start.Environment["SQUIRIX_JWT_ISSUER"] = issuer;
        start.Environment["SQUIRIX_JWT_AUDIENCE"] = audience;
        start.Environment["SQUIRIX_JWT_SIGNING_KEY"] = Convert.ToBase64String(key);
        var now = DateTime.UtcNow;
        var credentials = new SigningCredentials(new SymmetricSecurityKey(key), SecurityAlgorithms.HmacSha256);
        var token = new JwtSecurityToken(issuer, audience, null, now.AddMinutes(-1), now.AddMinutes(5), credentials);
        return new JwtSecurityTokenHandler().WriteToken(token);
    }

    private static ProcessStartInfo CreateStartInfo(string hostPath, string workingDirectory, string settingsPath)
    {
        var start = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
        {
            WorkingDirectory = workingDirectory,
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add("exec");
        start.ArgumentList.Add(hostPath);
        start.ArgumentList.Add("run");
        start.ArgumentList.Add("--settings");
        start.ArgumentList.Add(settingsPath);
        var names = new List<string>(start.Environment.Keys);
        for (var index = 0; index < names.Count; index++)
        {
            var name = names[index];
            if (name.StartsWith("SQUIRIX_", StringComparison.Ordinal))
                _ = start.Environment.Remove(name);
        }

        // The OS closes the runner's stdin writer even when Rider terminates it without running DisposeAsync.
        const string hooks = "DOTNET_STARTUP_HOOKS";
        var watcher = Path.Join(AppContext.BaseDirectory, "Squirix.ProcessWatch.dll");
        start.Environment[hooks] = start.Environment.TryGetValue(hooks, out var existing) && !string.IsNullOrEmpty(existing) ? watcher + Path.PathSeparator + existing : watcher;
        start.Environment["SQUIRIX_TEST_ROOT"] = workingDirectory;

        // Keep scratch files inside the host lifetime even when the test kills it. The parent owns port locks.
        start.Environment["TEMP"] = workingDirectory;
        start.Environment["TMP"] = workingDirectory;
        start.Environment["TMPDIR"] = workingDirectory;
        start.Environment["SQUIRIX_RESP_PORT"] = "0";
        start.Environment["DOTNET_PROCESSOR_COUNT"] = "2";
        start.Environment["Logging__LogLevel__Default"] = "Warning";
        return start;
    }

    private static async Task DisposeFailedStartAsync(Process? process)
    {
        if (process == null)
            return;

        using (process)
        {
            if (!process.HasExited)
                process.Kill(true);
            await process.WaitForExitAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    private static string Tail(string output)
    {
        const int retainedCharacters = 6000;
        return output.Length <= retainedCharacters ? output : output[^retainedCharacters..];
    }

    private static Process ThrowStartFailed() => throw new InvalidOperationException("The server process could not be started.");

    private async Task<string> DescribeExitAsync(CancellationToken cancellationToken)
    {
        var output = await ReadOutputTailAsync().ConfigureAwait(false);
        if (!output.Contains("AddressAlreadyInUse", StringComparison.Ordinal) || cancellationToken.IsCancellationRequested)
            return output;

        var port = output.Contains(ManagementUri.AbsoluteUri, StringComparison.Ordinal) ? ManagementUri.Port : Uri.Port;
        var sockets = await PortListenerProbe.DescribeSocketsAsync(port, CancellationToken.None).ConfigureAwait(false);
        return output + $"{Environment.NewLine}parent={Environment.ProcessId} child={Id} native={Uri} management={ManagementUri} port={port} {sockets}";
    }

    private async Task WaitForHealthAsync(bool waitForReady, bool clustered, CancellationToken cancellationToken)
    {
        // The management listener closes every response. Pace fresh TLS handshakes while all macOS voters are booting.
        var interval = TimeSpan.FromMilliseconds(clustered && OperatingSystem.IsMacOS() ? 250 : 50);
        var budget = TimeSpan.FromSeconds(clustered && waitForReady ? 60 : 30);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(budget);
        var endpoint = new Uri(ManagementUri, waitForReady ? "/health/ready" : "/health/live");
        var probe = new ServerStartupProbe(HttpClient, endpoint, _process, interval);
        try
        {
            await probe.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException error) when (timeout.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            var details = await probe.DescribeAsync(BearerToken, cancellationToken).ConfigureAwait(false);
            if (clustered && waitForReady && BearerToken == null)
                details += await probe.DescribeReplicationAsync(cancellationToken).ConfigureAwait(false);

            throw new TimeoutException($"Server process {_process.Id} did not pass {endpoint} within {budget}. {details}", error);
        }
        catch (InvalidOperationException error) when (_process.HasExited)
        {
            throw new InvalidOperationException(error.Message + await DescribeExitAsync(cancellationToken).ConfigureAwait(false), error);
        }
    }
}
