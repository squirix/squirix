using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Kills only the sealing leader while four RF5 voters stay online.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashSealingVoterAlone(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(5, false, nameof(CrashSealingVoterAlone), token);

    /// <summary>Kills the target leader after its first key and recovers its own journal after failover.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashApplyingVoterAlone(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(5, true, nameof(CrashApplyingVoterAlone), token);

    /// <summary>Recovers a sealed transfer on the two remaining RF3 voters without the sealing disk.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashSealingVoterAloneRf3(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(3, false, nameof(CrashSealingVoterAloneRf3), token);

    /// <summary>Replays the interrupted RF3 voter after the remaining majority has taken over.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task CrashApplyingVoterAloneRf3(CancellationToken token) => FullRestart.RangeRestart.RunSingleAsync(3, true, nameof(CrashApplyingVoterAloneRf3), token);

    private static partial class FullRestart
    {
        internal static partial class RangeRestart
        {
            internal static Task RunSingleAsync(int replicas, bool applying, string scenario, CancellationToken token) =>
                Environment.GetEnvironmentVariable(ChildRoot) is { Length: > 0 } root
                    ? RunSealerAsync(root, replicas, applying, token)
                    : RunSingleParentAsync(replicas, applying, scenario, token);

            private static async Task RunSingleParentAsync(int replicas, bool applying, string scenario, CancellationToken token)
            {
                using var directory = new TempDirectory("single-sealer");
                var nodes = Handoff.CreateNodes(replicas);
                ClusterIdentity? identity = null;
                var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
                using var owned = identity!;
                var voters = Handoff.CreateVoters(peers, replicas);
                var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [.. voters.AsSpan(0, 3)], replicas, [.. voters.AsSpan(3)]);
                var path = Path.Join(directory, "genesis.json");
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var victimIndex = SelectVoter(replicas);
                var victim = nodes[victimIndex];
                using var anchor = SharedClusterCertificates.CreateTrustAnchor();
                await File.WriteAllTextAsync(Path.Join(directory, "ca.pem"), anchor.ExportCertificatePem(), token);
                await File.WriteAllBytesAsync(Path.Join(directory, "voter.pfx"), SharedClusterCertificates.GetNodePfx(victim.NodeId), token);
                var hosts = new (ServerApplication App, Uri Address)[replicas];
                var network = new ReplicaNetworkFaults();
                var control = new CursorHosts((owned, nodes, peers), (path, directory), (hosts, voters, network, false));
                var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                DelayWorkers(control, resume.Task, null);
                var target = RangeGroupAllocation.InitialGroupId(manifest.ClusterId, victimIndex);
                try
                {
                    // The child must win a real election before it can seal or apply the transfer.
                    network.AdmitOnlyCandidate(target.ToString("N"), victim.NodeId);
                    var live = await StartSurvivorsAsync(hosts, control, victimIndex, token);
                    owned.ReleaseHeldInternalPort(victim.NodeId);
                    ListenPortPool.IntegrationTests.ReleasePort(victim.Uri.Port);
                    var observed = await KillAfterAckAsync(
                        directory,
                        scenario,
                        token,
                        () => DecideSingleAsync(live, target, network, token),
                        applying ? resume.SetResult : null);
                    _ = await Assert.That(observed.Loss!.Voter).IsEqualTo(victim.NodeId);
                    _ = await Assert.That(Decision(observed.View).Change.Successors[0].Owner).IsEqualTo(target);
                    if (!applying)
                    {
                        var parked = HandoffVolume.ParkVolume(directory, nodes, victim.Uri);
                        DamageParkedJournal(RangeVolume.Preflight(parked, manifest.ClusterId), target.ToString("N"));
                        resume.SetResult();
                    }

                    await VerifyRecoveryAsync(live, observed, token, true);
                    if (applying)
                    {
                        File.Delete(path);
                        await control.OpenNodeAsync(victimIndex, token, true);
                        await VerifyReopenedAsync(hosts[victimIndex].App, manifest.ClusterId, observed, token);
                    }
                }
                finally
                {
                    network.RestoreCandidates();
                    await CloseAsync(hosts);
                }
            }

            private static async Task<(ServerApplication App, Uri Address)[]> StartSurvivorsAsync(
                (ServerApplication App, Uri Address)[] hosts, CursorHosts control, int victimIndex, CancellationToken token)
            {
                var replicas = hosts.Length;
                for (var i = 0; i < replicas; i++)
                {
                    if (i != victimIndex)
                        await control.OpenNodeAsync(i, token);
                }

                var live = Array.FindAll(hosts, static host => host.App != null);
                _ = await Assert.That(live.Length).IsEqualTo(replicas - 1);
                if (replicas == GenesisManifest.MetadataVoters)
                    _ = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token);
                return live;
            }

            private static async Task DecideSingleAsync((ServerApplication App, Uri Address)[] live, Guid target, ReplicaNetworkFaults network, CancellationToken token)
            {
                // The child signalled ready. All candidates are eligible before any writes or range reservation.
                network.RestoreCandidates();
                var metadata = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
                var before = catalog.Current!;
                var parent = Resolve(before, Primary).Parent;
                _ = await Assert.That(parent.Owner).IsNotEqualTo(target);
                var source = await FindLeaderAsync(live, parent.Owner.ToString("N"), null, token);
                await WaitForCatalogAsync(source, before.Revision, token);
                await PutAsync(source, Primary, "catalog-ready", token);
                await PutAsync(source, KeyInRange(in parent, "second"), "second-confirmed", token);
                var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Decided, token);
            }

            private static async Task VerifyReopenedAsync(ServerApplication app, Guid cluster, Observation observed, CancellationToken token)
            {
                var claim = RangeHandoffProof.Identity(cluster, Decision(observed.View).Change);
                var catalog = app.Services.Require<CatalogHostState>();
                var registry = app.Services.Require<ReplicaGroupRegistry>();
                await (catalog, registry, claim).WaitUntilAsync(
                    static state => state.catalog.Current is { } view &&
                        RangeHandoffProof.Find(view, state.claim) is { Released: > 0, Aborted: false } &&
                        state.registry.TryGetLog(state.claim.Target.ToString("N"), out _),
                    TimeSpan.FromSeconds(15),
                    TimeProvider.System,
                    token);
                await VerifyRestartedAsync(app, claim, observed.Loss!.Interrupted!.Value, token, Primary);
            }

            private static int SelectVoter(int replicas)
            {
                // Leave the first catalog voter online. The victim must prefer a group other than the source.
                var last = RangeInitialPlacement.Route(Guid.Empty, Guid.Empty, replicas - 1, replicas);
                return RangePartitioner.Hash(Primary) >= last.Start ? replicas - 2 : replicas - 1;
            }

            private static async Task RunSealerAsync(string root, int replicas, bool applying, CancellationToken token)
            {
                var path = Path.Join(root, "genesis.json");
                var manifest = JsonSerializer.Deserialize(await File.ReadAllBytesAsync(path, token), CatalogGenesisJsonContext.Default.GenesisManifest)!;
                var members = manifest.Members;
                var peers = new ServerPeer[replicas];
                for (var i = 0; i < replicas; i++)
                    peers[i] = new ServerPeer { NodeId = members[i].NodeId, Uri = members[i].NativeAddress, InterNodeUri = members[i].PeerAddress };

                _ = await Assert.That(members.Length).IsEqualTo(replicas);
                var victimIndex = SelectVoter(replicas);
                var self = members[victimIndex];
                var node = new ClusterNode(self.NodeId, self.NativeAddress);
                var tls = new MtlsOptions
                {
                    InternalListenPort = self.PeerAddress.Port,
                    CaPath = Path.Join(root, "ca.pem"),
                    CertPfxPath = Path.Join(root, "voter.pfx"),
                };
                using var identity = new ClusterIdentity();
                await using var app = await VoterHost.StartBoundVoterAsync(
                    identity,
                    (node, peers, replicas, null),
                    (path, Path.Join(root, node.NodeId)),
                    token,
                    configuration: (null, null, null, ManualWorker.Suppress<CatalogHandoffWorker>, null),
                    childTls: tls);
                var group = RangeGroupAllocation.InitialGroupId(manifest.ClusterId, victimIndex);
                var leader = await FindLeaderAsync([(app, node.Uri)], group.ToString("N"), null, token, TimeSpan.FromSeconds(25));
                await using var output = new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true };
                await output.WriteLineAsync((Marker + "ready").AsMemory(), token);
                var catalog = app.Services.Require<CatalogHostState>();
                await catalog.WaitUntilAsync(static host => host.Current?.Ranges?.Metadata.Decisions is [{ Decision: > 0 }], token);
                var view = catalog.Current!;
                var decision = Decision(view);
                _ = await Assert.That(decision.Ready!.Value.Term).IsEqualTo(leader.Term);
                _ = await Assert.That(decision.Applied).IsNull();
                _ = await Assert.That(decision.Published).IsEqualTo(0UL);
                var claim = RangeHandoffProof.Identity(manifest.ClusterId, decision.Change);
                var image = await ReadSealedAsync(leader, claim, token, Primary);
                var evidence = node.NodeId + "," + Convert.ToBase64String(image.Bytes.Span);
                if (applying)
                {
                    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    if (leader.Committer.Applier.RangeParticipant is not RangeParticipant participant)
                        throw new InvalidOperationException("The replica must have an active range participant.");
                    participant.ItemApplied = async stopping =>
                    {
                        entered.SetResult();
                        await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, stopping);
                    };
                    await output.WriteLineAsync((Marker + "armed").AsMemory(), token);
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);
                    evidence += "," + await VerifyStoppedPrefixAsync(leader, claim, token);
                    _ = await Assert.That(Decision(catalog.Current!)).IsEqualTo(decision);
                }

                await SignalAsync(decision.DecisionTerm, evidence, view, token);
                await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
            }
        }
    }
}
