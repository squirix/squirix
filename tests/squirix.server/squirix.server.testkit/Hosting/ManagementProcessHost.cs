using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;

namespace Squirix.Server.TestKit.Hosting;

internal static class ManagementProcessHost
{
    internal static async Task RunAsync(string secret, CancellationToken token)
    {
        var path = Path.Join(Environment.GetEnvironmentVariable("SQUIRIX_TEST_ROOT"), "appsettings.json");
        var options = await Configurator.CreateHostingOptionsAsync(settingsPath: path, cancellationToken: token).ConfigureAwait(false);
        options.AuthorizeClusterRead = (_, bearer, _) => ValueTask.FromResult(
            string.Equals(bearer, secret, StringComparison.Ordinal) ? ReadAccess.Read : ReadAccess.Unauthenticated);
        var actor = Guid.NewGuid();
        options.AuthorizeClusterCommand = (_, kind, bearer, _) => ValueTask.FromResult(
            Allowed(kind) && string.Equals(bearer, secret, StringComparison.Ordinal)
                ? CommandGrant.Administer(actor)
                : CommandGrant.Forbidden);
        var server = await SquirixServer.StartAsync(options, token).ConfigureAwait(false);
        await using var lifetime = server.ConfigureAwait(false);
        while (true)
        {
            var result = await server.Cluster.GetTopologyAsync(cancellationToken: token).ConfigureAwait(false);
            if (result.IsSuccess && result.Topology.Ranges.Length == 8)
            {
                var view = result.Topology;
                var map = new JsonObject();
                foreach (var range in view.Ranges)
                    map[range.RangeId.ToString("D")] = range.OwnerGroupId;

                var file = Path.Join(Path.GetDirectoryName(options.DataDirectory), $"observed-{Environment.ProcessId}.json");
                await File.WriteAllTextAsync(file + ".tmp", map.ToJsonString(), token).ConfigureAwait(false);
                File.Move(file + ".tmp", file);
                break;
            }

            await Task.Delay(50, token).ConfigureAwait(false);
        }

        await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, server.ApplicationStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    private static bool Allowed(CommandKind kind) => kind is CommandKind.ApplyPlacement or CommandKind.TransferLeadership or
        CommandKind.MoveReplica or CommandKind.RemoveNode or CommandKind.EnrollPlacementHost or CommandKind.DeclareGroup or CommandKind.Expand;
}
