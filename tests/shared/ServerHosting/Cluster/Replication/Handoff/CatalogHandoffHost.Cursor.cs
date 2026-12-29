using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed class CursorHosts
    {
        private readonly (ClusterIdentity Identity, ClusterNode[] Nodes, ServerPeer[] Peers) _network;
        private readonly (string Manifest, string Directory) _paths;
        private readonly ((ServerApplication App, Uri Address)[] Hosts, CatalogNodeIdentity[] Voters, ReplicaNetworkFaults? Faults, bool UseResp) _settings;
        private int? _concurrency;

        private Action<TestServiceCollection> _schedule = ManualWorker.Suppress<CatalogHandoffWorker>;

        internal CursorHosts(
            (ClusterIdentity Identity, ClusterNode[] Nodes, ServerPeer[] Peers) network,
            (string Manifest, string Directory) paths,
            ((ServerApplication App, Uri Address)[] Hosts, CatalogNodeIdentity[] Voters, ReplicaNetworkFaults? Faults, bool UseResp) settings)
        {
            _network = network;
            _paths = paths;
            _settings = settings;
        }

        internal TimeProvider? Clock { get; set; }

        internal string StorageDirectory => _paths.Directory;

        internal bool UseFastElections { get; init; }

        internal void EnableWorker(Action<TestServiceCollection> configure, int concurrency = 2)
        {
            _concurrency = concurrency;
            _schedule = configure;
        }

        internal async Task OpenNodeAsync(int slot, CancellationToken token, bool recovering = false)
        {
            var node = _network.Nodes[slot];
            var disk = Path.Join(_paths.Directory, node.NodeId);
            var resp = _settings.UseResp ? _settings.Voters[slot].RespAddress : null;
            var app = await VoterHost.StartDataVoterAsync(
                _network.Identity,
                (node, _network.Peers, _network.Nodes.Length),
                recovering ? null : _paths.Manifest,
                disk,
                token,
                configuration: (resp, null, Clock, Configure, _concurrency));
            _settings.Hosts[slot] = (app, node.Uri);
            return;

            void Configure(TestServiceCollection services)
            {
                if (_network.Nodes.Length == 5)
                {
                    var history = new PeerExchangeHistory();
                    _ = services.AddSingleton(history).AddSingleton<Action<PeerExchangeTiming>>(history.Record);
                }

                if (UseFastElections && Clock == null)
                {
                    var timing = TestElectionTiming.ProductDefaults with
                    {
                        ElectionTimeout = TimeSpan.FromMilliseconds(700),
                        MaxJitter = TimeSpan.FromMilliseconds(500),
                        LeaderWaitTimeout = TestElectionTiming.ProductDefaults.Round,
                    };
                    _ = services.RemoveAll<ElectionTimerOptions>().AddSingleton(timing.ToOptions(node.NodeId));
                }

                (_settings.Faults?.Bind(node.NodeId, _schedule) ?? _schedule)(services);
            }
        }

        internal Task RestartAsync(Uri endpoint, CancellationToken token) => OpenNodeAsync(Array.FindIndex(_network.Nodes, node => node.Uri == endpoint), token);

        internal async Task RestartWithoutGenesisAsync(CancellationToken token, PartitionBallots? trace = null)
        {
            _ = await StopVotersAsync();
            File.Delete(_paths.Manifest);
            if (trace != null)
            {
                trace.MarkHeal();
                _settings.Faults!.Recovery = trace;
            }

            await StartAllAsync(token, true);
        }

        internal async Task StartAllAsync(CancellationToken token, bool recovering = false)
        {
            using var timing = new StageTiming(recovering ? "recovery" : "startup");

            // Await every startup, including on failure, before the fixture disposes any hosts.
            var starts = new Task[_network.Nodes.Length];
            for (var index = 0; index < starts.Length; index++)
                starts[index] = OpenNodeAsync(index, token, recovering);

            await Task.WhenAll(starts);
        }

        internal async Task<string[]> StopVotersAsync()
        {
            using var timing = new StageTiming("stop-all");
            var volumes = new string[_settings.Hosts.Length];
            for (var index = 0; index < _settings.Hosts.Length; index++)
            {
                if (_settings.Hosts[index].App == null)
                    throw new InvalidOperationException("A full stop requires all voters to be running.");
                volumes[index] = Path.Join(_paths.Directory, _network.Nodes[index].NodeId);
            }

            await TransferRunner.StopHostsAsync(_settings.Hosts);
            return volumes;
        }
    }

    private static partial class CursorHandoff
    {
        private const string NativeAfter = "native-after-move";
        private const string NativeBefore = "native-before-freeze";
        private const string PrefixValue = "durable-prefix";
        private const string RespAfter = "resp-after-move";
        private const string RespBefore = "resp-before-freeze";

        internal static async Task RunAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (ReplicaNetworkFaults Faults, CursorHosts Nodes) control,
            CursorSchedule cursor,
            CancellationToken token,
            Guid? selectedTarget = null)
        {
            var initial = hosts[0].App.Services.Require<CatalogHostState>();
            await initial.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(35), TimeProvider.System, token);
            var view = initial.Current!;
            var parent = view.Ranges!.Routes[1];
            var keys = CursorKeys.For(in parent);
            var target = selectedTarget ?? Other(view.Groups!, parent.Owner);
            var groups = (Source: parent.Owner.ToString("N"), Target: target.ToString("N"));
            var pair = await ResolvePairAsync();
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, view.Revision, token);
            await PutNativeAsync(pair.Source, keys.Prefix, PrefixValue, token);
            var boundary = HandoffBoundary.FromKey(CursorWire.Cache, Encoding.UTF8.GetBytes(keys.Prefix));
            var plan = Guid.NewGuid();
            var prefix = await ReserveRangeAsync(metadata, parent, target, plan, null, boundary, token);
            metadata = await ReleaseSetupAsync(hosts, metadata, prefix, token);
            var released = State(metadata);
            var first = await VerifyPrefixAsync(released, prefix, parent);

            // Prefix publication can span a data election. Build the tail hints from the current terms.
            pair = await ResolvePairAsync();
            await CreateRace.WaitForViewsAsync(pair, released.Revision, token);
            await ReadPrefixAsync(pair.Target, keys.Prefix, prefix.Attempt, token);

            var tail = await ReserveRangeAsync(metadata, parent, target, plan, boundary, null, token);
            _ = await Assert.That(Proof(State(metadata), tail).Reservation).IsGreaterThan(first.Released);
            await CreateRace.WaitForViewsAsync(pair, State(metadata).Revision, token);
            await WriteTailAsync(pair.Source, keys, NativeBefore, RespBefore, token);
            await AdvanceToAsync(metadata, tail, CursorCut.Frozen, token);
            var freeze = await RangeHandoffDriver.ReadLocalAsync(pair.Source.Committer, parent.Owner, tail, token);
            _ = await Assert.That(freeze!.Step).IsEqualTo(RangeTransferStep.Freeze);
            var state = new CursorState(keys, prefix, tail, freeze);
            await VerifyFencedAsync(pair, state, token);
            if (cursor != CursorSchedule.AfterPublication)
            {
                if (cursor != CursorSchedule.RestartFrozen)
                    await DecideTailAsync(metadata, pair, state, token);
                if (cursor is CursorSchedule.RestartFrozen or CursorSchedule.RestartDecided)
                    await RestartCursorAsync((hosts, control.Nodes), metadata, pair, state, token);
                else
                    await ReplaceBeforePublicationAsync((hosts, control.Nodes.RestartAsync), pair, metadata, state, cursor == CursorSchedule.TargetFirst, token);
                return;
            }

            await ReplaceAfterPublicationAsync(hosts, control, metadata, pair.Source, state, token);
            return;

            Task<(Authority Source, Authority Target)> ResolvePairAsync()
            {
                return cursor == CursorSchedule.AfterPublication ? CreateRace.FindAsync(hosts, groups, null, token) : SeparateAsync(hosts, groups, control.Faults, token);
            }
        }

        private static async Task ReplaceAfterPublicationAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (ReplicaNetworkFaults Faults, CursorHosts Nodes) control,
            Authority metadata,
            Authority priorSource,
            CursorState state,
            CancellationToken token)
        {
            var groups = state.Groups;
            var keys = state.Keys;
            var tail = state.Tail;
            var before = State(metadata);
            await priorSource.App.DisposeAsync();
            var electedSource = await FindLeaderAsync(hosts, groups.Source, priorSource.App, token);
            _ = await Assert.That(electedSource.Term).IsGreaterThan(priorSource.Term);
            var newMetadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, priorSource.App, token);
            await WaitForCatalogAsync(newMetadata, before.Revision, token);
            await VerifyCursorAsync(before, State(newMetadata), state);
            await control.Nodes.RestartAsync(priorSource.Address, token);
            var separated = await SeparateAsync(hosts, groups, control.Faults, token);
            await CreateRace.WaitForViewsAsync(separated, before.Revision, token);
            await DecideTailAsync(newMetadata, separated, state, token);
            var settled = await ResumeWorkerAsync(newMetadata, tail, token);
            await VerifySingleOwnerAsync(separated, settled, state, token);
            await separated.Target.App.DisposeAsync();
            var successor = await FindLeaderAsync(hosts, groups.Target, separated.Target.App, token);
            _ = await Assert.That(successor.Term).IsGreaterThan(separated.Target.Term);
            await WaitForCatalogAsync(successor, settled.Revision, token);
            await ReadTailAsync(successor, keys, NativeAfter, RespAfter, token);
            await ReadPrefixAsync(successor, keys.Prefix, Guid.Empty, token);
            var source = await FindLeaderAsync(hosts, groups.Source, separated.Target.App, token);
            await RefuseNativeAsync(source, state, false, token);
            var (other, _) = Array.Find(hosts, entry => entry.App != separated.Target.App && entry.App != successor.App);
            await ReadForwardedAsync(source.App == successor.App ? other : source.App, keys, token);
        }

        private static async Task<(Authority Source, Authority Target)> SeparateAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (string Source, string Target) groups,
            ReplicaNetworkFaults faults,
            CancellationToken token)
        {
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            if (pair.Source.App != pair.Target.App)
                return pair;

            var node = pair.Target.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var cut = faults.HoldAppend(node, groups.Target, RpcOperationIdentity.New());
            cut.Isolate();
            var target = await FindLeaderAsync(hosts, groups.Target, pair.Source.App, token);
            cut.Heal();
            return (pair.Source, target);
        }

        private static async Task<RangeDecision> VerifyPrefixAsync(CatalogCheckpoint released, RangeTransferIdentity prefix, RangeRoute parent)
        {
            var first = Proof(released, prefix);
            _ = await Assert.That(first.Released).IsGreaterThan(first.Published);
            _ = await Assert.That(first.Published).IsGreaterThan(first.Decision);
            _ = await Assert.That(released.Ranges!.Routes[1]).IsEqualTo(parent);
            return first;
        }

        private sealed record CursorKeys(string Prefix, string NativeTail, string RespTail, string Missing)
        {
            internal static CursorKeys For(in RangeRoute range)
            {
                var selected = new SortedDictionary<ulong, string>();
                for (var i = 0; i < 65536 && selected.Count < 4; i++)
                {
                    var key = string.Create(CultureInfo.InvariantCulture, $"cursor-{i}");
                    var hash = RangePartitioner.Hash(key);
                    if (hash >= range.Start && hash < range.End)
                        selected[hash] = key;
                }

                if (selected.Count != 4)
                    throw new InvalidOperationException("Four distinct hashes are required in the source range.");
                var keys = new string[4];
                selected.Values.CopyTo(keys, 0);
                return new CursorKeys(keys[0], keys[1], keys[2], keys[3]);
            }
        }

        private sealed record CursorState(CursorKeys Keys, RangeTransferIdentity Prefix, RangeTransferIdentity Tail, RangeTransferRecord Freeze)
        {
            internal (string Source, string Target) Groups => (Tail.Parent.Owner.ToString("N"), Tail.Target.ToString("N"));
        }
    }
}
