#:property TargetFramework=net11.0
#:property PublishAot=false
#:property ImplicitUsings=disable
#:project ../../src/squirix.server/Squirix.Server.csproj

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server;
using Squirix.Server.Clustering;

if (args is not ["run", "--settings", var settings, "--metrics"] || !File.Exists(settings))
    throw new InvalidDataException("Expected run --settings PATH --metrics with an existing settings file.");

var mode = Environment.GetEnvironmentVariable("SQUIRIX_SWEEP_MODE");
var ready = Environment.GetEnvironmentVariable("SQUIRIX_SWEEP_READY");
if (mode is not ("pinned" or "observe" or "automatic") || string.IsNullOrWhiteSpace(ready) ||
    !Path.IsPathFullyQualified(ready) || !Directory.Exists(Path.GetDirectoryName(ready)))
    throw new InvalidDataException("A valid placement mode and an absolute run-specific readiness path are required.");

var options = await Configurator.CreateHostingOptionsAsync(
    static configuration =>
    {
        configuration.MetricsEnabled = true;
        configuration.PrometheusMetricsEnabled = true;
    },
    settings,
    cancellationToken: CancellationToken.None).ConfigureAwait(false);
if (!options.PersistenceEnabled || !options.ReplicationEnabled || !options.QuorumReadsEnabled ||
    !options.AutomaticFailoverEnabled || options.ReplicaCount is not (3 or 5))
    throw new InvalidDataException("A durable RF3 or RF5 cluster with quorum reads and automatic failover is required.");

var server = await SquirixServer.StartAsync(options, CancellationToken.None).ConfigureAwait(false);
await using var lifetime = server.ConfigureAwait(false);
var stopping = server.ApplicationStopping;
try
{
    while (!File.Exists(ready))
    {
        if (await ConfirmAsync(server, mode, stopping).ConfigureAwait(false))
        {
            await PublishAsync(ready, mode, stopping).ConfigureAwait(false);
            break;
        }

        await Task.Delay(TimeSpan.FromMilliseconds(250), TimeProvider.System, stopping).ConfigureAwait(false);
    }

    var published = await File.ReadAllTextAsync(ready, stopping).ConfigureAwait(false);
    if (!string.Equals(published, mode, StringComparison.Ordinal))
        throw new InvalidDataException("The confirmed catalog mode differs from the requested sweep mode.");

    await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, stopping).ConfigureAwait(false);
}
catch (OperationCanceledException) when (stopping.IsCancellationRequested)
{
    // Normal process shutdown, including during leader election.
}

static async Task<bool> ConfirmAsync(SquirixServer server, string mode, CancellationToken token)
{
    var paused = string.Equals(mode, "pinned", StringComparison.Ordinal);
    var observe = string.Equals(mode, "observe", StringComparison.Ordinal);
    try
    {
        var read = await server.Cluster.GetPlacementAsync(token).ConfigureAwait(false);
        if (!read.IsSuccess)
            return false;

        var policy = read.Policy;
        if (policy.PendingOperation != null)
            return false;

        if (policy.IsPaused == paused && policy.IsObserveOnly == observe && policy.MaxConcurrentTransfers == 1 &&
            policy.AllowsLeaderTransfers && policy.AllowsReplicaMoves && policy.AllowsRangeTransfers && policy.AllowsRangeSplits && policy.AllowsRangeMerges)
            return true;

        policy.IsPaused = paused;
        policy.IsObserveOnly = observe;
        policy.MaxConcurrentTransfers = 1;
        policy.AllowsLeaderTransfers = true;
        policy.AllowsReplicaMoves = true;
        policy.AllowsRangeTransfers = true;
        policy.AllowsRangeSplits = true;
        policy.AllowsRangeMerges = true;
        _ = await server.Cluster.ApplyPlacementAsync(policy, token).ConfigureAwait(false);

        // A new quorum read must confirm the edit even if the call returned success.
        return false;
    }
    catch (InvalidOperationException) when (!token.IsCancellationRequested)
    {
        // Followers, unready catalogs and uncertain edits must re-read on the current leader.
        return false;
    }
}

static async Task PublishAsync(string path, string mode, CancellationToken token)
{
    var temporary = $"{path}.{Guid.NewGuid():N}.tmp";
    try
    {
        await File.WriteAllTextAsync(temporary, mode, token).ConfigureAwait(false);
        File.Move(temporary, path);
    }
    catch (IOException) when (File.Exists(path))
    {
        // A competing leader published first. The caller checks its exact contents.
    }
    finally
    {
        File.Delete(temporary);
    }
}
