using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Kills every voter after the published target acknowledges a write and before the source retires.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(150_000)]
    public Task CrashDuringPublishedCleanup(CancellationToken token) => FullRestart.ProcessCrash.RunAsync(token);

    private static partial class FullRestart
    {
        internal static partial class ProcessCrash
        {
            private const string ChildRoot = "SQUIRIX_TEST_PENDING_CLEANUP_CHILD";
            private const string Marker = "SQUIRIX_TARGET_ACK=";
            private const int Width = 5;

            internal static async Task RunAsync(CancellationToken token, bool interruptApply = false)
            {
                if (Environment.GetEnvironmentVariable(ChildRoot) is { Length: > 0 } root)
                {
                    await RunChildAsync(root, interruptApply, token);
                    return;
                }

                using var directory = new TempDirectory("published-cleanup-crash");
                var observed = await KillAfterAckAsync(directory, interruptApply, token);
                _ = await Assert.That(observed.View.Transfers[0].Batch!.PublishedActivation == null).IsEqualTo(interruptApply);
                await RecoverAsync(directory, observed, token);
            }

            private static async Task RunChildAsync(string root, bool interruptApply, CancellationToken token)
            {
                var nodes = new ClusterNode[Width];
                for (var index = 0; index < nodes.Length; index++)
                    nodes[index] = new ClusterNode($"n{index + 1}", GetNextHttpUri());

                ClusterIdentity? identity = null;
                var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
                using var owned = identity!;
                var voters = new CatalogNodeIdentity[Width];
                for (var index = 0; index < voters.Length; index++)
                    voters[index] = Voter(peers[index], index + 1);

                var manifest = new GenesisManifest(1, Guid.NewGuid(), [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)])
                {
                    DataMembers = [.. voters.AsSpan(GenesisManifest.MetadataVoters)],
                };
                var path = Path.Join(root, "genesis.json");
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var hosts = new (ServerApplication App, Uri Address)[Width];
                try
                {
                    var control = new CursorHosts((owned, nodes, peers), (path, root), (hosts, voters, null, false));
                    if (interruptApply)
                        control.EnableWorker(Squirix.Transport.Wire.RedisHashSlot.GetSlot(Key), ApplyGate.Attach);
                    await control.StartAllAsync(token);
                    File.Delete(path);
                    if (interruptApply)
                        await InterruptAsync(hosts, token);
                    else
                        await AcknowledgeAsync(hosts, token);
                    await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
                }
                finally
                {
                    await CloseAsync(hosts);
                }
            }

            private static async Task AcknowledgeAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
            {
                var paused = await PauseAsync(hosts, true, token);
                var pending = await ActivateOnlyAsync(hosts, paused, token);
                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var ack = await PublishAndWriteAsync(hosts, paused.Claim, pending, token);
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var claim = CatalogTransferLedger.Find(view.Transfers, paused.Claim.Slot)!;
                _ = await Assert.That(claim.Batch!.PublishedActivation).IsEqualTo(ack.Applied);
                _ = await Assert.That(view.Slots!.Find(claim.Slot)).IsEqualTo(paused.Owner);

                // This evidence travels over stdout only. Recovery has no copy to import into the five volumes.
                var source = await FindLeaderAsync(hosts, claim.Source.ToString("N"), null, token);
                _ = await Assert.That(source.Committer.Applier.SourceAuthority!.Read(claim.Slot)?.Frozen?.Position).IsEqualTo(claim.Batch.Decision!.Freeze);
                var packed = Convert.ToBase64String(CatalogCheckpointStore.Pack(view));
                var marker = $"{Marker}{metadata.Term}|{ack.Expected}|{packed}";
                await using var output = new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true };
                await output.WriteLineAsync(marker.AsMemory(), token);
            }

            private static async Task<Observation> KillAfterAckAsync(string directory, bool interruptApply, CancellationToken token)
            {
                var info = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
                {
                    UseShellExecute = false,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                };
                info.ArgumentList.Add("exec");
                info.ArgumentList.Add(Path.Join(AppContext.BaseDirectory, "Squirix.Server.IntegrationTests.dll"));
                info.ArgumentList.Add("--treenode-filter");
                var scenario = interruptApply ? nameof(CrashDuringTargetApply) : nameof(CrashDuringPublishedCleanup);
                info.ArgumentList.Add($"/*/*/CatalogHandoffElectionHostingTests/{scenario}");
                info.ArgumentList.Add("--results-directory");
                info.ArgumentList.Add(Path.Join(directory, "child-results"));
                info.Environment[ChildRoot] = directory;
                using var child = ThrowHelper.Required(Process.Start(info), "Could not start the handoff crash fixture.");
                var errors = child.StandardError.ReadToEndAsync(token);
                try
                {
                    var line = await ReadAckAsync(child, errors, token);
                    child.Kill(true);
                    await child.WaitForExitAsync(token);
                    _ = await errors;
                    _ = await Assert.That(child.ExitCode).IsNotEqualTo(0);
                    var fields = line[Marker.Length..].Split('|');
                    var before = CatalogCheckpointStore.Decode(Convert.FromBase64String(fields[2]));
                    return new Observation(before, ulong.Parse(fields[0], CultureInfo.InvariantCulture), fields[1]);
                }
                finally
                {
                    if (!child.HasExited)
                    {
                        child.Kill(true);
                        await child.WaitForExitAsync(CancellationToken.None);
                    }
                }
            }

            private static async Task<string> ReadAckAsync(Process child, Task<string> errors, CancellationToken token)
            {
                var diagnostic = new StringBuilder();
                while (await child.StandardOutput.ReadLineAsync(token) is { } line)
                {
                    if (line.StartsWith(Marker, StringComparison.Ordinal))
                        return line;
                    if (diagnostic.Length < 4096)
                        _ = diagnostic.AppendLine(line);
                }

                throw new InvalidOperationException($"The child exited before the acknowledgement. {diagnostic} {await errors}");
            }

            private static async Task RecoverAsync(string directory, Observation observed, CancellationToken token)
            {
                var view = observed.View;
                _ = await Assert.That(view.Transfers.Length).IsEqualTo(1);
                var claim = view.Transfers[0];
                var activation = claim.Batch!.PublishedActivation;
                if (activation != null)
                    await VerifyDurablePublicationAsync(directory, view, claim, token);
                var hosts = new (ServerApplication App, Uri Address)[Width];
                var peers = new ServerPeer[Width];
                for (var index = 0; index < peers.Length; index++)
                {
                    var member = view.Membership!.FindNode($"n{index + 1}")!;
                    peers[index] = new ServerPeer { NodeId = member.NodeId, Uri = member.NativeAddress, InterNodeUri = member.PeerAddress };
                }

                using var identity = new ClusterIdentity();
                try
                {
                    for (var index = 0; index < peers.Length; index++)
                    {
                        var peer = peers[index];
                        var node = new ClusterNode(peer.NodeId, peer.Uri);
                        var app = await VoterHost.StartBoundVoterAsync(
                            identity,
                            (node, peers, Width, peer.InterNodeUri!.Port),
                            null,
                            Path.Join(directory, node.NodeId),
                            token,
                            configuration: (null, null, null, null, claim.Slot));
                        hosts[index] = (app, node.Uri);
                    }

                    var paused = new Paused(view.Slots!.Find(claim.Slot), claim, view.Revision, observed.Term);
                    if (activation != null)
                    {
                        await VerifyPublicationAsync(hosts, paused, new PendingPublication(view, activation.Value, observed.Expected), token);
                    }
                    else
                    {
                        var parts = observed.Expected.Split(',');
                        var position = new HandoffLogPosition(ulong.Parse(parts[0], CultureInfo.InvariantCulture), ulong.Parse(parts[1], CultureInfo.InvariantCulture));
                        await VerifyPublicationAsync(hosts, paused, new PendingPublication(view, position), token);
                        var target = await FindLeaderAsync(hosts, claim.Target.ToString("N"), null, token);
                        await VerifyValueAsync(target.Address, SecondKey, "second-confirmed", token);
                    }
                }
                finally
                {
                    await CloseAsync(hosts);
                }
            }

            private static async Task VerifyDurablePublicationAsync(string directory, CatalogCheckpoint before, CatalogTransferClaim claim, CancellationToken token)
            {
                var recovered = false;
                foreach (var member in before.Membership!.Admissions)
                {
                    var store = new CatalogCheckpointStore(Path.Join(directory, member.Node.NodeId));
                    if (await store.ReadAsync(token) is not { } saved || saved.Revision < claim.Batch!.PublicationIndex)
                        continue;

                    _ = await Assert.That(saved.ClusterId).IsEqualTo(before.ClusterId);
                    _ = await Assert.That(CatalogTransferLedger.Find(saved.Transfers, claim.Slot)).IsEqualTo(claim);
                    recovered = true;
                }

                _ = await Assert.That(recovered).IsTrue();
            }

            private static async Task CloseAsync((ServerApplication App, Uri Address)[] hosts)
            {
                foreach (var (app, _) in hosts)
                {
                    if (app != null)
                        await app.DisposeAsync();
                }
            }

            private sealed record Observation(CatalogCheckpoint View, ulong Term, string Expected);
        }
    }
}
