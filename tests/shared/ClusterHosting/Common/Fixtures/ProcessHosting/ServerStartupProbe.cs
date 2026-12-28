using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

/// <summary>Observes the management listener without letting one health request consume the entire startup window.</summary>
internal sealed class ServerStartupProbe
{
    private readonly HttpClient _client;
    private readonly Uri _endpoint;
    private readonly TimeSpan _interval;
    private readonly Process _process;
    private int _attempts;
    private string? _lastResponse;
    private string? _lastTransport;

    internal ServerStartupProbe(HttpClient client, Uri endpoint, Process process, TimeSpan interval)
    {
        _client = client;
        _endpoint = endpoint;
        _process = process;
        _interval = interval;
    }

    internal static bool ConfigureDiagnostics(ProcessStartInfo start)
    {
        var clustered = start.Environment.ContainsKey("SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT");
        if (!clustered || !OperatingSystem.IsMacOS())
            return clustered;
        start.Environment["Logging__LogLevel__Squirix.Server.Node.Services.ReplicaElectionService"] = "Information";
        start.Environment["Logging__LogLevel__Squirix.Server.Node.Services.CatalogBootstrapService"] = "Information";
        return clustered;
    }

    internal async Task<string> DescribeAsync(string? bearerToken, CancellationToken token)
    {
        var resources = DescribeResources();
        if (_lastResponse == null)
            return resources;

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(token);
        budget.CancelAfter(TimeSpan.FromSeconds(2));
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(_endpoint, "/health/ready/details"));
        if (bearerToken != null)
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);

        try
        {
            using var response = await _client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, budget.Token).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode)
                return $"{resources} Readiness details returned HTTP {response.StatusCode:D}.";

            await using var stream = await response.Content.ReadAsStreamAsync(budget.Token).ConfigureAwait(false);
            using var reader = new StreamReader(stream);
            var buffer = new char[4000];
            var read = await reader.ReadBlockAsync(buffer, budget.Token).ConfigureAwait(false);
            return $"{resources} Readiness details: {new string(buffer, 0, read)}";
        }
        catch (Exception error) when (error is HttpRequestException or IOException || (error is OperationCanceledException && !token.IsCancellationRequested))
        {
            return $"{resources} Readiness details unavailable: {error.Message}";
        }
    }

    internal async Task<string> DescribeReplicationAsync(CancellationToken token)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(token);
        budget.CancelAfter(TimeSpan.FromSeconds(2));
        try
        {
            var metrics = await _client.GetStringAsync(new Uri(_endpoint, "/metrics"), budget.Token).ConfigureAwait(false);
            return ReplicationDetails(metrics);
        }
        catch (Exception error) when (error is HttpRequestException or IOException || (error is OperationCanceledException && !token.IsCancellationRequested))
        {
            return $" Replica observations unavailable: {error.Message}";
        }
    }

    internal async Task WaitAsync(CancellationToken token)
    {
        while (true)
        {
            token.ThrowIfCancellationRequested();
            if (_process.HasExited)
                throw new InvalidOperationException($"Server exited with {_process.ExitCode} before answering {_endpoint}.");

            if (await CheckAsync(token).ConfigureAwait(false))
                return;

            await Task.Delay(_interval, TimeProvider.System, token).ConfigureAwait(false);
        }
    }

    private static string ReplicationDetails(string metrics)
    {
        var result = new StringBuilder();
        foreach (var line in metrics.AsSpan().EnumerateLines())
        {
            if (line.StartsWith("squirix_replication_role{") || line.StartsWith("squirix_replication_term{") || line.StartsWith("squirix_replication_commit_index{") ||
                line.StartsWith("squirix_replication_applied_index{") || line.StartsWith("squirix_replication_ready{") || line.StartsWith("squirix_replication_quorum_available{"))
                _ = result.AppendLine().Append(line);
        }

        return result.Length == 0 ? " No replica observations." : result.ToString();
    }

    private async Task<bool> CheckAsync(CancellationToken token)
    {
        _attempts++;
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token);
        attempt.CancelAfter(TimeSpan.FromSeconds(5));
        try
        {
            using var response = await _client.GetAsync(_endpoint, attempt.Token).ConfigureAwait(false);
            _lastResponse = $"HTTP {response.StatusCode:D}";
            return response.IsSuccessStatusCode;
        }
        catch (HttpRequestException error) when (error.HttpRequestError == HttpRequestError.ConnectionError || (error.HttpRequestError == HttpRequestError.SecureConnectionError &&
                                                                                                                error.GetBaseException() is SocketException
                                                                                                                {
                                                                                                                    SocketErrorCode: SocketError.ConnectionReset
                                                                                                                    or SocketError.ConnectionAborted,
                                                                                                                }))
        {
            _lastTransport = $"{error.HttpRequestError}: {error.GetBaseException().Message}";
            return false;
        }
        catch (OperationCanceledException) when (attempt.IsCancellationRequested && !token.IsCancellationRequested)
        {
            _lastTransport = "individual health request exceeded 5 seconds";
            return false;
        }
    }

    private string DescribeResources()
    {
        var summary =
            $"Health attempts {_attempts}, last response {_lastResponse ?? "none"}, last transport error {_lastTransport ?? "none"}, runner logical CPU count {Environment.ProcessorCount}.";
        try
        {
            _process.Refresh();
            return _process.HasExited
                ? $"{summary} Child exit code {_process.ExitCode}."
                : string.Create(
                    CultureInfo.InvariantCulture,
                    $"{summary} Child CPU {_process.TotalProcessorTime.TotalSeconds:F2}s, working set {_process.WorkingSet64 / (1024 * 1024)} MiB.");
        }
        catch (InvalidOperationException)
        {
            return summary;
        }
    }
}
