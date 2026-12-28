using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;
using Uri = System.Uri;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Verifies recovery of an interrupted learner on real mTLS listeners.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogLearnerHostingTests : NodeIntegrationTestBase
{
    /// <summary>A learner cannot replace a voter while its installation or committed suffix is interrupted.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(125_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task RecoversInterruptedSnapshotAndSuffix(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var volumes = new TempDirectory("catalog-interrupted-learner");
        var genesis = RangeHostingManifest.Create(Guid.NewGuid(), [CatalogTestHost.Voter(peers[0], 1), CatalogTestHost.Voter(peers[1], 2), CatalogTestHost.Voter(peers[2], 3)]);
        var applicant = CatalogTestHost.Voter(peers[3], 4);
        var path = Path.Join(volumes, "genesis.json");
        var network = new ReplicaNetworkFaults();
        using var install = new InterruptedInstall(applicant.NodeId);
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var started = await CatalogTestHost.VoterHost.StartVotersAsync(
                CatalogTestHost.StartVoterAsync(
                    owned,
                    (nodes[0], peers),
                    path,
                    Path.Join(volumes, "a"),
                    token,
                    configuration: (null, null, null, network.Bind("n1", install.Bind))),
                CatalogTestHost.StartVoterAsync(
                    owned,
                    (nodes[1], peers),
                    path,
                    Path.Join(volumes, "b"),
                    token,
                    configuration: (null, null, null, network.Bind("n2", install.Bind))));
            await using var a = started[0];
            await using var b = started[1];
            var originals = (First: a, Second: b);
            var endpoints = (First: nodes[0].Uri, Second: nodes[1].Uri);
            var catalog = a.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges?.Revision > 0, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var firstRange = catalog.Current!.Ranges!.Routes[0];
            install.Arm(firstRange.Owner);
            var snapshotKey = CatalogTestHost.KeyInRange(in firstRange, "interrupted-image");
            await CatalogTestHost.WriteToLeaderAsync(originals, endpoints, snapshotKey, token);

            var settings = new JoinOptions
            {
                PeerAddress = applicant.PeerAddress,
                NativeAddress = applicant.NativeAddress,
                RespAddress = applicant.RespAddress,
                Seeds = [CatalogTestHost.JoinSeed(peers[0]), CatalogTestHost.JoinSeed(peers[1])],
            };
            await using var learner = await CatalogTestHost.StartVoterAsync(owned, (nodes[3], peers), null, Path.Join(volumes, "d"), token, (settings, genesis.ClusterId));
            await CatalogTestHost.EnrollHostAsync(originals, applicant.NodeId, token);
            await CatalogTestHost.AssignLearnerAsync(originals, firstRange.Owner, applicant.NodeId, nodes[2].NodeId, token);
            await VerifyInterruptedLearnerAsync(originals, learner, (endpoints, firstRange, snapshotKey), (network, install), token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, genesis.Voters, applicant);
        }
    }

    private static async Task VerifyInterruptedLearnerAsync(
        (ServerApplication First, ServerApplication Second) originals,
        ServerApplication candidate,
        ((Uri First, Uri Second) Endpoints, RangeRoute Range, string SnapshotKey) data,
        (ReplicaNetworkFaults Network, InterruptedInstall Install) faults,
        CancellationToken token)
    {
        var group = data.Range.Owner.ToString("N");
        var (first, retry) = await faults.Install.WaitForRetryAsync(token);
        _ = await Assert.That(first).IsNotEqualTo(retry);
        _ = await Assert.That(faults.Install.AcceptedChunks).IsGreaterThanOrEqualTo(2);
        var registry = candidate.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(group, out var copy)).IsTrue();
        var learner = copy!;
        _ = await Assert.That((await learner.GetRetentionAsync(token)).SnapshotIndex).IsEqualTo(0UL);
        await VerifyLearnerIsNonvoterAsync(candidate, learner, group, token);

        var suffixKey = CatalogTestHost.KeyInRange(in data.Range, "interrupted-suffix");
        var request = CatalogTestHost.CreateWrite(suffixKey);
        using var suffix = faults.Network.HoldAppend(null, group, request.OperationId, "n4");
        faults.Install.Resume();
        await faults.Install.WaitForInstalledAsync(token);
        await CatalogTestHost.WriteToLeaderAsync(originals, data.Endpoints, suffixKey, token, request);
        suffix.ResumeLearnerReplies();

        var entry = await suffix.WaitForEntryAsync(token);
        var status = await learner.GetStatusAsync(token);
        _ = await Assert.That(status.MemberState).IsEqualTo(GroupMemberState.Complete);
        var snapshotIndex = (await learner.GetRetentionAsync(token)).SnapshotIndex;
        _ = await Assert.That(snapshotIndex).IsGreaterThan(0UL);
        _ = await Assert.That(snapshotIndex).IsLessThan(entry.LogIndex);
        _ = await Assert.That(status.CommitIndex).IsLessThan(entry.LogIndex);
        var local = candidate.Services.Require<OwnerCache>().Value;
        _ = await Assert.That(StoredValueProbe.Text((await local.GetEntryAsync(new CacheKey("default", data.SnapshotKey), token))?.Value)).IsEqualTo("catalog-ready");
        _ = await Assert.That(await local.GetEntryAsync(new CacheKey("default", suffixKey), token)).IsNull();
        await VerifyLearnerIsNonvoterAsync(candidate, learner, group, token);

        await VerifyLearnerCannotReplaceQuorumAsync(originals, candidate, data, (group, status.CurrentTerm, faults.Network), token);
        suffix.Release();
        await (Learner: learner, Index: entry.LogIndex).WaitUntilValueAsync(
            static async (state, stopping) => (await state.Learner.GetStatusAsync(stopping)).CommitIndex >= state.Index,
            TimeSpan.FromSeconds(35),
            token);
        await (local, suffixKey).WaitUntilValueAsync(
            static async (state, stopping) => string.Equals(
                StoredValueProbe.Text((await state.local.GetEntryAsync(new CacheKey("default", state.suffixKey), stopping))?.Value),
                "catalog-ready",
                StringComparison.Ordinal),
            token);
        await CatalogTestHost.VerifyCatchUpBarrierAsync((originals.First, candidate), data.Range.Owner, learner, token);
    }

    private static async Task VerifyLearnerCannotReplaceQuorumAsync(
        (ServerApplication First, ServerApplication Second) originals,
        ServerApplication candidate,
        ((Uri First, Uri Second) Endpoints, RangeRoute Range, string SnapshotKey) data,
        (string Group, ulong Term, ReplicaNetworkFaults Network) partition,
        CancellationToken token)
    {
        var absent = CatalogTestHost.KeyInRange(in data.Range, "interrupted-absent");
        var (endpoint, term) = await DynamicTopologyProbe.FindLeaderAsync(data.Endpoints.First, data.SnapshotKey, data.Range.Epoch, null, token);
        _ = await Assert.That(term).IsEqualTo(partition.Term);
        var verified = await DynamicMinorityNativeProbe.VerifiedRoute.CaptureAsync(
            endpoint,
            (partition.Group, data.Range.Epoch, term),
            "default",
            [(data.SnapshotKey, "catalog-ready"), (absent, null)],
            token);
        partition.Network.CutDataVoters(partition.Group, "n1", "n2");
        try
        {
            var a = originals.First.Services.Require<ReplicaGroupCommitters>();
            var b = originals.Second.Services.Require<ReplicaGroupCommitters>();
            var d = candidate.Services.Require<ReplicaGroupCommitters>();
            await (a, b, d, partition.Group).WaitUntilAsync(
                static state => state.a.FindAuthorized(state.Group) == null && state.b.FindAuthorized(state.Group) == null && state.d.FindAuthorized(state.Group) == null,
                TimeSpan.FromSeconds(12),
                TimeProvider.System,
                token);
            await verified.VerifyRefusalAsync(data.Endpoints.First, token);
            await verified.VerifyRefusalAsync(data.Endpoints.Second, token);
        }
        finally
        {
            partition.Network.RestoreDataVoters();
        }
    }

    private static async Task VerifyLearnerIsNonvoterAsync(ServerApplication candidate, IFollowerLog log, string group, CancellationToken token)
    {
        var registry = candidate.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.IsLearner(group)).IsTrue();
        _ = await Assert.That(candidate.Services.Require<ReplicaGroupCommitters>().FindAuthorized(group)).IsNull();
        var status = await log.GetStatusAsync(token);
        _ = await Assert.That(status.VotingConfiguration?.CanVote("n4")).IsNotEqualTo(true);
    }

    private sealed class InterruptedInstall : IDisposable
    {
        private readonly TaskCompletionSource _installed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<string> _interrupted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly string _node;
        private readonly TaskCompletionSource _resume = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<string> _retried = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _acceptedChunks;
        private string? _group;

        internal InterruptedInstall(string node)
        {
            _node = node;
        }

        internal int AcceptedChunks => Volatile.Read(ref _acceptedChunks);

        public void Dispose() => Resume();

        internal void Arm(Guid group) => Volatile.Write(ref _group, group.ToString("N"));

        internal void Bind(TestServiceCollection services) => _ = services.RemoveAll<IReplicaTransferGateway>()
                                                                          .AddSingleton<IReplicaTransferGateway>(sp => new Gateway(
                                                                               new ReplicaTransferRpcGateway(sp.Require<IServerClientPool>()),
                                                                               this));

        internal void Resume() => _ = _resume.TrySetResult();

        internal Task WaitForInstalledAsync(CancellationToken token) => _installed.Task.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, token);

        internal async Task<(string First, string Retry)> WaitForRetryAsync(CancellationToken token)
        {
            var first = await _interrupted.Task.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, token);
            var retry = await _retried.Task.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, token);
            return (first, retry);
        }

        private bool Matches(string node, string group) =>
            string.Equals(node, _node, StringComparison.Ordinal) && string.Equals(group, Volatile.Read(ref _group), StringComparison.Ordinal);

        private sealed class Gateway : IReplicaTransferGateway
        {
            private readonly InterruptedInstall _fault;
            private readonly IReplicaTransferGateway _inner;

            internal Gateway(IReplicaTransferGateway inner, InterruptedInstall fault)
            {
                _inner = inner;
                _fault = fault;
            }

            public Task<ReplicaTransferReply> AbortAsync(string nodeId, ReplicaRpcHeader header, string transferId, CancellationToken cancellationToken) =>
                _inner.AbortAsync(nodeId, header, transferId, cancellationToken);

            public Task<ReplicaTransferReply> BeginAsync(
                string nodeId,
                ReplicaRpcHeader header,
                string transferId,
                ReplicaTransferBaseline baseline,
                CancellationToken cancellationToken) => _inner.BeginAsync(nodeId, header, transferId, baseline, cancellationToken);

            public async Task<ReplicaTransferReply> SendAsync(string nodeId, ReplicaRpcHeader header, ReplicaTransferMessage message, CancellationToken cancellationToken)
            {
                var selected = _fault.Matches(nodeId, header.GroupId);
                if (selected && message.Step == ReplicaTransferStep.End)
                {
                    if (_fault._interrupted.TrySetResult(message.TransferId))
                        throw new IOException("The learner snapshot ended before durable installation.");

                    var firstRetry = _fault._retried.TrySetResult(message.TransferId);
                    await _fault._resume.Task.WaitAsync(cancellationToken);
                    if (firstRetry)
                        throw new IOException("The paused retry ended before durable installation.");
                }

                var reply = await _inner.SendAsync(nodeId, header, message, cancellationToken);
                if (selected && reply.Success)
                {
                    if (message.Step == ReplicaTransferStep.Snapshot)
                        _ = Interlocked.Increment(ref _fault._acceptedChunks);

                    if (message.Step == ReplicaTransferStep.End)
                        _ = _fault._installed.TrySetResult();
                }

                return reply;
            }
        }
    }
}
