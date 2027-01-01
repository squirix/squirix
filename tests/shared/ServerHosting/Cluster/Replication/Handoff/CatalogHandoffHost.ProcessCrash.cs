using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal static partial class FullRestart
    {
        /// <summary>Coordinates the child crash and verifies recovery on the surviving voters.</summary>
        internal static partial class RangeRestart
        {
            private const string Cache = "default";
            private const string ChildRoot = "SQUIRIX_TEST_PENDING_CLEANUP_CHILD";
            private const string Marker = "SQUIRIX_TARGET_ACK=";
            private const string Primary = "range-crash-primary";
            private const int Width = 5;

            internal enum CrashStage
            {
                /// <summary>Stop during cleanup after the new owner has accepted a write.</summary>
                PublishedCleanup = 0,

                /// <summary>Recover without the volume that sealed the transfer.</summary>
                SealingVolumeLost = 1,

                /// <summary>Interrupt application of the target image.</summary>
                TargetApply = 2,
            }

            internal static async Task ElectSuccessorAsync((ServerApplication App, Uri Address)[] hosts, Authority incumbent, ReplicaNetworkFaults network, CancellationToken token)
            {
                var (successor, address) = Array.Find(hosts, host => host.App != incumbent.App);
                var candidate = successor.Services.Require<CatalogHostState>().LocalNodeId;
                network.AdmitOnlyCandidate(CatalogLogCommand.GroupId, candidate);
                try
                {
                    var before = incumbent.Committer.Tenure;
                    var authorized = before?.Authorized;
                    incumbent.Committer.Election!.Voting.YieldLeadership(incumbent.Term);
                    var elected = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, incumbent.App, token);
                    await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                        $"catalog yield incumbent={incumbent.Address} expectedTerm={incumbent.Term} observedTerm={before?.Term} authorizedBeforeYield={authorized} candidate={candidate} expected={address} elected={elected.Address} term={elected.Term}"
                           .AsMemory(),
                        token);
                    _ = await Assert.That(elected.Address).IsEqualTo(address);
                    _ = await Assert.That(elected.Term).IsGreaterThan(incumbent.Term);
                }
                finally
                {
                    network.RestoreCandidates();
                }
            }

            internal static async Task RunAsync(string filter, CrashStage stage, CancellationToken token)
            {
                if (Environment.GetEnvironmentVariable(ChildRoot) is { Length: > 0 } root)
                {
                    await RunChildAsync(root, stage, token);
                    return;
                }

                using var directory = new TempDirectory("published-cleanup-crash");
                var observed = await KillAfterAckAsync(directory, filter, token, volumeLost: stage == CrashStage.SealingVolumeLost);
                _ = await Assert.That(Decision(observed.View).Published == 0).IsEqualTo(stage != CrashStage.PublishedCleanup);
                await RecoverAsync(directory, observed, token);
            }

            internal static async Task VerifyElectionBeforeReserveAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
            {
                var (leader, _, id) = await DecideAsync(hosts, true, token, network);
                await CursorHandoff.AdvanceToAsync(leader, id, CursorHandoff.CursorCut.Released, token);
                var view = leader.App.Services.Require<CatalogHostState>().Current!;
                _ = await Assert.That(Decision(view).Released).IsGreaterThan(0UL);
                await VerifyValueAsync(leader.Address, Primary, "catalog-ready", token);
            }

            private static async Task AcknowledgeAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
            {
                var (metadata, target, id) = await DecideAsync(hosts, false, token);
                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Confirmed, token);
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var claim = Decision(view);
                _ = await Assert.That(claim.Published).IsGreaterThan(claim.Decision);
                _ = await Assert.That(claim.Released).IsEqualTo(0UL);
                _ = await Assert.That(Resolve(view, Primary).Parent).IsEqualTo(claim.Change.Successors[0]);
                await WaitForCatalogAsync(target, view.Revision, token);
                const string updated = "published-before-restart";
                await PutAsync(target, Primary, updated, token);

                // Evidence travels over stdout only. Recovery must use the five original volumes.
                var source = await FindLeaderAsync(hosts, id.Parent.Owner.ToString("N"), null, token);
                var frozen = await RangeHandoffDriver.ReadLocalAsync(source.Committer, id.Parent.Owner, id, token);
                _ = await Assert.That(frozen?.Step).IsEqualTo(RangeTransferStep.Freeze);
                _ = await Assert.That(frozen?.Position).IsEqualTo(claim.Barrier);
                await SignalAsync(metadata.Term, updated, view, token);
            }

            private static async Task CloseAsync((ServerApplication App, Uri Address)[] hosts)
            {
                foreach (var (app, _) in hosts)
                {
                    if (app != null)
                        await app.DisposeAsync();
                }
            }

            private static bool ContainsReceipt(GroupIdempotencyRecord[] receipts, string expectedKey)
            {
                foreach (var receipt in receipts)
                {
                    if (string.Equals(Encoding.UTF8.GetString(receipt.RoutingKey.Span), expectedKey, StringComparison.Ordinal))
                        return true;
                }

                return false;
            }

            private static async Task<(Authority Metadata, Authority Target, RangeTransferIdentity Id)> DecideAsync(
                (ServerApplication App, Uri Address)[] hosts,
                bool second,
                CancellationToken token,
                ReplicaNetworkFaults? election = null)
            {
                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(35));
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                using (var timing = new StageTiming("initial-ranges"))
                    await CatalogElectionDiagnostics.WaitForInitialRangesAsync(hosts, catalog, token);
                var initial = catalog.Current!;
                var parent = Resolve(initial, Primary).Parent;
                var target = Other(initial.Groups!, parent.Owner);
                var pair = await CreateRace.FindAsync(hosts, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
                await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
                await PutAsync(pair.Source, Primary, "catalog-ready", token);
                if (second)
                    await PutAsync(pair.Source, KeyInRange(in parent, "second"), "second-confirmed", token);

                if (election != null)
                    await ElectSuccessorAsync(hosts, metadata, election, token);

                // The data quorum and catalog quorum can elect independently while the writes are in flight.
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, initial.Revision, token);
                catalog = metadata.App.Services.Require<CatalogHostState>();
                var current = catalog.Current!;
                _ = await Assert.That(Resolve(current, Primary).Parent).IsEqualTo(parent);
                foreach (var group in new[] { parent.Owner, target })
                {
                    var configuration = RangeDecisionLedger.Configuration(initial, group);
                    _ = await Assert.That(configuration).IsGreaterThan(0UL);
                    _ = await Assert.That(RangeDecisionLedger.Configuration(current, group)).IsEqualTo(configuration);
                }

                RangeTransferIdentity id;
                try
                {
                    id = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
                }
                catch (ServerCallException error)
                {
                    var details = await CatalogElectionDiagnostics.DescribeAsync(hosts, CatalogLogCommand.GroupId, null, token);
                    throw new InvalidOperationException(
                        $"Reservation failed on {catalog.LocalNodeId}, selected term={metadata.Term}, initial revision={initial.Revision}. {details}",
                        error);
                }

                await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Decided, token);
                var decided = catalog.Current!;
                _ = await Assert.That(Decision(decided).Published).IsEqualTo(0UL);
                await CreateRace.WaitForViewsAsync(pair, decided.Revision, token);
                return (metadata, pair.Target, id);
            }

            private static RangeDecision Decision(CatalogCheckpoint view) =>
                view.Ranges?.Metadata.Decisions is { Length: 1 } decisions && !decisions[0].Aborted && decisions[0].Decision > 0
                    ? decisions[0]
                    : throw new InvalidDataException("Expected exactly one durable range decision.");

            private static async Task<Observation> KillAfterAckAsync(
                string directory,
                string filter,
                CancellationToken token,
                Func<Task>? onReady = null,
                Action? onArmed = null,
                bool volumeLost = false)
            {
                var info = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
                {
                    UseShellExecute = false,
                    RedirectStandardOutput = true,
                    RedirectStandardError = true,
                };
                info.ArgumentList.Add("exec");
                info.ArgumentList.Add(Path.Join(AppContext.BaseDirectory, "Squirix.ChaosTests.dll"));
                info.ArgumentList.Add("--treenode-filter");
                info.ArgumentList.Add(filter);
                info.ArgumentList.Add("--results-directory");
                info.ArgumentList.Add(Path.Join(directory, "child-results"));
                info.Environment[ChildRoot] = directory;
                using var child = ThrowHelper.Required(Process.Start(info), "Could not start the handoff crash fixture.");
                var errors = child.StandardError.ReadToEndAsync(token);
                try
                {
                    if (onReady != null)
                    {
                        _ = await Assert.That(await ReadAckAsync(child, errors, token)).IsEqualTo(Marker + "ready");
                        await onReady();
                    }

                    if (onArmed != null)
                    {
                        _ = await Assert.That(await ReadAckAsync(child, errors, token)).IsEqualTo(Marker + "armed");
                        onArmed();
                    }

                    var line = await ReadAckAsync(child, errors, token);
                    child.Kill(true);
                    await child.WaitForExitAsync(token);
                    _ = await errors;
                    _ = await Assert.That(child.ExitCode).IsNotEqualTo(0);
                    var fields = line[Marker.Length..].Split('|');
                    var before = CatalogCheckpointStore.DecodeRange(Convert.FromBase64String(fields[2]));
                    var term = ulong.Parse(fields[0], CultureInfo.InvariantCulture);
                    if (onReady == null && !volumeLost)
                        return new Observation(before, term, fields[1]);

                    var seal = fields[1].Split(',');
                    HandoffLogPosition? applied = onArmed != null
                        ? new HandoffLogPosition(ulong.Parse(seal[2], CultureInfo.InvariantCulture), ulong.Parse(seal[3], CultureInfo.InvariantCulture))
                        : null;
                    return new Observation(before, term, string.Empty, new LostSeal(seal[0], Convert.FromBase64String(seal[1]), applied));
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

            private static async Task PutAsync(Authority endpoint, string key, string value, CancellationToken token)
            {
                var catalog = endpoint.App.Services.Require<CatalogHostState>().Current!;
                var hint = Resolve(catalog, key).Hint(catalog.ClusterId, endpoint.Term);
                _ = await Assert.That(hint.GroupId).IsEqualTo(endpoint.Committer.GroupId);
                using var channel = CreateBinaryChannel(endpoint.Address);
                var request = CreateWrite(key);
                request.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } };
                _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, request, SetAsyncResponse.Parser, token);
                await VerifyValueAsync(endpoint.Address, key, value, token);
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
                var claim = Decision(view);
                _ = await Assert.That(claim.Released).IsEqualTo(0UL);
                if (claim.Published > 0)
                    await VerifyDurablePublicationAsync(directory, view, claim, token);
                var hosts = new (ServerApplication App, Uri Address)[observed.Loss == null ? Width : Width - 1];
                var peers = new ServerPeer[Width];
                for (var index = 0; index < peers.Length; index++)
                {
                    var member = view.Membership!.FindNode($"n{index + 1}")!;
                    peers[index] = new ServerPeer { NodeId = member.NodeId, Uri = member.NativeAddress, InterNodeUri = member.PeerAddress };
                }

                if (observed.Loss is { } lost)
                {
                    var victim = Array.Find(peers, peer => string.Equals(peer.NodeId, lost.Voter, StringComparison.Ordinal)) ??
                                 ThrowHelper.Throw<ServerPeer>(new InvalidDataException("Unknown sealing voter."));
                    await HandoffVolume.DamageParkedJournalAsync(Path.Join(directory, victim.NodeId), view.ClusterId, claim.Change.Successors[0].Owner.ToString("N"), token);
                }

                using var identity = new ClusterIdentity();
                try
                {
                    var started = 0;
                    for (var index = 0; index < peers.Length; index++)
                    {
                        var peer = peers[index];
                        if (string.Equals(peer.NodeId, observed.Loss?.Voter, StringComparison.Ordinal))
                            continue;

                        var node = new ClusterNode(peer.NodeId, peer.Uri);
                        var app = await VoterHost.StartBoundVoterAsync(identity, (node, peers, Width, peer.InterNodeUri!.Port), (null, Path.Join(directory, node.NodeId)), token);
                        hosts[started++] = (app, node.Uri);
                    }

                    await VerifyRecoveryAsync(hosts, observed, token);
                }
                finally
                {
                    await CloseAsync(hosts);
                }
            }

            private static NativeRangeAuthority Resolve(CatalogCheckpoint view, string key) =>
                NativeRangeAuthority.TryResolve(view, Cache, key, out var route) && route.Attempt == Guid.Empty
                    ? route
                    : throw new InvalidDataException("Missing authoritative range.");

            private static async Task RunChildAsync(string root, CrashStage stage, CancellationToken token)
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

                var manifest = RangeHostingManifest.Create(
                    Guid.NewGuid(),
                    [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)],
                    Width,
                    [.. voters.AsSpan(GenesisManifest.MetadataVoters)]);
                var path = Path.Join(root, "genesis.json");
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var hosts = new (ServerApplication App, Uri Address)[Width];
                try
                {
                    var control = new CursorHosts((owned, nodes, peers), (path, root), (hosts, voters, null, false));
                    await control.StartAllAsync(token);
                    File.Delete(path);
                    if (stage == CrashStage.SealingVolumeLost)
                        await SealAsync(hosts, token);
                    else if (stage == CrashStage.TargetApply)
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

            private static async Task SealAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
            {
                var (metadata, target, id) = await DecideAsync(hosts, true, token);
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var claim = Decision(view);
                _ = await Assert.That(claim.Ready!.Value.Term).IsEqualTo(target.Term);
                _ = await Assert.That(claim.Applied).IsNull();
                var sealedImage = await ReadSealedAsync(target, id, token, Primary);
                var voter = target.App.Services.Require<CatalogHostState>().LocalNodeId;

                // The parent uses these bytes only as an oracle. No image is supplied to recovery.
                await SignalAsync(metadata.Term, voter + "," + Convert.ToBase64String(sealedImage.Bytes.Span), view, token);
            }

            private static async Task SignalAsync(ulong term, string value, CatalogCheckpoint view, CancellationToken token)
            {
                var packed = Convert.ToBase64String(CatalogCheckpointStore.Pack(view));
                var marker = $"{Marker}{term}|{value}|{packed}";
                await using var output = new StreamWriter(Console.OpenStandardOutput());
                output.AutoFlush = true;
                await output.WriteLineAsync(marker.AsMemory(), token);
            }

            private static async Task VerifyClusterAsync(
                (ServerApplication App, Uri Address)[] hosts,
                CatalogCheckpoint before,
                CatalogCheckpoint settled,
                RangeTransferIdentity id,
                CancellationToken token)
            {
                _ = await Assert.That(settled.ClusterId).IsEqualTo(before.ClusterId);
                foreach (var group in new[] { id.Parent.Owner, id.Target })
                {
                    var prior = before.Groups!.FindPlacement(group)!;
                    var active = settled.Groups!.FindPlacement(group)!;
                    _ = await Assert.That(active.Proof).IsEqualTo(prior.Proof);
                    _ = await Assert.That(active.EffectiveVoters.AsSpan().SequenceEqual(prior.EffectiveVoters.AsSpan())).IsTrue();
                }

                foreach (var (app, _) in hosts)
                {
                    var state = app.Services.Require<CatalogHostState>();
                    await (state, settled.Revision).WaitUntilAsync(static view => view.state.Current?.Revision >= view.Revision, token);
                    _ = await Assert.That(state.Genesis!.Manifest.ClusterId).IsEqualTo(before.ClusterId);
                    _ = await Assert.That(state.Genesis.LocalIncarnation).IsEqualTo(before.Membership!.FindNode(state.LocalNodeId)!.Incarnation);
                }
            }

            private static async Task VerifyCreationAsync((Authority Source, Authority Target) pair, RangeTransferIdentity id, CatalogCheckpoint settled, CancellationToken token)
            {
                var key = KeyInRange(id.Parent, "activated-unpublished");
                var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var source = new ClusterDirectHint(pair.Source.Committer.GroupId, id.Parent.Epoch, pair.Source.Term)
                {
                    Range = new NativeRangeStamp(id.Cluster, id.Parent.Id, id.SourceConfiguration, Guid.Empty, RangePartitioner.Hash(key)),
                };
                var old = TryCreateAsync(pair.Source, source, "source");
                var current = TryCreateAsync(pair.Target, Resolve(settled, key).Hint(id.Cluster, pair.Target.Term), "target");
                gate.SetResult();
                var outcomes = await Task.WhenAll(old, current);
                _ = await Assert.That(outcomes[0]).IsNull();
                _ = await Assert.That(outcomes[1]).IsTrue();
                await VerifyValueAsync(pair.Target.Address, key, "target", token);
                return;

                async Task<bool?> TryCreateAsync(Authority leader, ClusterDirectHint hint, string value)
                {
                    using var channel = CreateBinaryChannel(leader.Address);
                    var create = new TryAddEntryAsyncRequest
                    {
                        CacheName = Cache,
                        Key = key,
                        OperationId = RpcOperationIdentity.New(),
                        Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
                    };
                    await gate.Task.WaitAsync(token);
                    try
                    {
                        return (await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.TryAddEntry, create, TryAddAsyncResponse.Parser, token)).Added;
                    }
                    catch (ServerCallException failure) when (PublicBinaryChannel.IsExplicitRefusal(failure))
                    {
                        return null;
                    }
                }
            }

            private static async Task VerifyDurablePublicationAsync(string directory, CatalogCheckpoint before, RangeDecision claim, CancellationToken token)
            {
                var recovered = false;
                foreach (var member in before.Membership!.Admissions)
                {
                    var data = RangeVolume.Preflight(Path.Join(directory, member.Node.NodeId), before.ClusterId);
                    if (await ReadPublicationAsync(data, claim.Published, token) is not { } saved)
                        continue;

                    _ = await Assert.That(saved.ClusterId).IsEqualTo(before.ClusterId);
                    var durable = Decision(saved);
                    _ = await Assert.That(durable.Change.SameAs(claim.Change)).IsTrue();
                    _ = await Assert.That(durable with { Change = claim.Change }).IsEqualTo(claim);
                    recovered = true;
                }

                _ = await Assert.That(recovered).IsTrue();
            }

            private static async Task<CatalogCheckpoint?> ReadPublicationAsync(string data, ulong published, CancellationToken token)
            {
                var store = new CatalogCheckpointStore(data, rangeFormat: true);
                var saved = await store.ReadAsync(token);
                if (saved == null || saved.Revision >= published)
                    return saved;

                // Inspect the committed suffix without publishing a checkpoint before the real restart.
                const string group = CatalogLogCommand.GroupId;
                await using var log = new FollowerLog(data, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
                await log.OpenAsync(token);
                var status = await log.GetStatusAsync(token);
                TestContext.GetRequiredCurrent().Output.WriteLine($"Publication={published} checkpoint={saved.Revision} commit={status.CommitIndex} applied={status.LastAppliedIndex}");
                if (status.CommitIndex < published)
                    return null;

                var genesis = await Assert.That(await new CatalogGenesisStore(data).ReadAsync(token)).IsNotNull();
                if (saved.Revision < status.LastAppliedIndex)
                    saved = await CatalogLogReplay.RestoreAppliedAsync(log, genesis, saved, Math.Min(status.LastAppliedIndex, published), token);

                // A crash can also leave committed commands above the durable applied watermark.
                while (saved.Revision < published)
                {
                    var entries = await CatalogLogReplay.ReadReplayBatchAsync(log, saved.Revision, status.LastAppliedIndex, token);
                    for (var i = 0; i < entries.Count && saved.Revision < published; i++)
                    {
                        var entry = entries[i];
                        _ = await Assert.That(entry.LogIndex).IsEqualTo(saved.Revision + 1);
                        var next = CatalogLogApply.Apply(saved, genesis, in entry, true);
                        next.Validate();
                        saved.ValidateSuccessor(next);
                        saved = next;
                    }
                }

                return saved;
            }

            private static async Task VerifyPublicationAsync(
                (ServerApplication App, Uri Address)[] hosts,
                Observation observed,
                (Authority Metadata, Authority Source, Authority Target) pair,
                (RangeDecision Prior, RangeDecision Proof) decisions,
                RangeTransferIdentity id,
                ulong revision,
                CancellationToken token)
            {
                var (prior, proof) = decisions;
                var published = await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, id.Target, id, token);
                _ = await Assert.That(published?.Step).IsEqualTo(RangeTransferStep.Publish);
                _ = await Assert.That(published!.Seal).IsEqualTo(prior.Ready);
                _ = await Assert.That(published.Decision).IsEqualTo(new HandoffLogPosition(prior.Decision, prior.DecisionTerm));
                _ = await Assert.That(published.Publication).IsEqualTo(new HandoffLogPosition(proof.Published, proof.PublicationTerm));
                if (prior.Published != 0)
                {
                    _ = await Assert.That((proof.Published, proof.Applied)).IsEqualTo((prior.Published, prior.Applied));
                    await VerifyValueAsync(pair.Target.Address, Primary, observed.Expected, token);
                }
                else if (observed.Loss == null)
                {
                    var parts = observed.Expected.Split(',');
                    var position = new HandoffLogPosition(ulong.Parse(parts[0], CultureInfo.InvariantCulture), ulong.Parse(parts[1], CultureInfo.InvariantCulture));
                    _ = await Assert.That(proof.Applied).IsEqualTo(position);
                    await VerifyValueAsync(pair.Target.Address, Primary, "catalog-ready", token);
                    await VerifyValueAsync(pair.Target.Address, KeyInRange(id.Parent, "second"), "second-confirmed", token);
                }
                else
                {
                    _ = await Assert.That(pair.Target.Term).IsGreaterThan(prior.Ready!.Value.Term);
                    var survivors = Array.ConvertAll(hosts, static host => host.App.Services.Require<CatalogHostState>().LocalNodeId);
                    foreach (var leader in new[] { pair.Metadata, pair.Source, pair.Target })
                        await VerifySurvivorsAsync(leader, survivors, revision, token);
                    if (observed.Loss.Interrupted is { } position)
                        _ = await Assert.That(proof.Applied).IsEqualTo(position);
                    var bytes = observed.Loss.Image;
                    _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(bytes, out _, out var offset, out var size)).IsTrue();
                    _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes.AsSpan(offset, size), out _, out var receipts)).IsTrue();
                    foreach (var expectedKey in new[] { Primary, KeyInRange(id.Parent, "second") })
                        _ = await Assert.That(ContainsReceipt(receipts, expectedKey)).IsTrue();
                    await VerifyReceiptsAsync(pair.Target, id, receipts, proof.Applied!.Value, token);
                    await VerifyValueAsync(pair.Target.Address, Primary, "catalog-ready", token);
                    await VerifyValueAsync(pair.Target.Address, KeyInRange(id.Parent, "second"), "second-confirmed", token);
                }
            }

            private static async Task VerifyRecoveryAsync(
                (ServerApplication App, Uri Address)[] hosts,
                Observation observed,
                CancellationToken token,
                bool catalogStayedOnline = false)
            {
                var before = observed.View;
                var prior = Decision(before);
                var id = RangeHandoffProof.Identity(before.ClusterId, prior.Change);
                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
                if (catalogStayedOnline)
                    _ = await Assert.That(metadata.Term).IsGreaterThanOrEqualTo(observed.Term);
                else
                    _ = await Assert.That(metadata.Term).IsGreaterThan(observed.Term);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                await (catalog, id).WaitUntilAsync(
                    static state => RangeHandoffProof.Find(state.catalog.Current, state.id) is { Released: > 0, Aborted: false },
                    TimeSpan.FromSeconds(35),
                    TimeProvider.System,
                    token);
                var settled = catalog.Current!;
                var proof = Decision(settled);
                _ = await Assert.That(proof.Change.SameAs(prior.Change)).IsTrue();
                _ = await Assert.That((proof.Reservation, proof.Decision, proof.DecisionTerm)).IsEqualTo((prior.Reservation, prior.Decision, prior.DecisionTerm));
                _ = await Assert.That((proof.Barrier, proof.Ready, proof.Digest)).IsEqualTo((prior.Barrier, prior.Ready, prior.Digest));
                _ = await Assert.That(proof.Released).IsGreaterThan(proof.Published);
                _ = await Assert.That(Resolve(settled, Primary).Parent).IsEqualTo(prior.Change.Successors[0]);
                _ = await Assert.That(prior.Change.Successors[0].Epoch).IsEqualTo(id.Parent.Epoch + 1);
                await VerifyClusterAsync(hosts, before, settled, id, token);
                var pair = await CreateRace.FindAsync(hosts, (id.Parent.Owner.ToString("N"), id.Target.ToString("N")), null, token);
                await CreateRace.WaitForViewsAsync(pair, settled.Revision, token);
                await VerifyPublicationAsync(hosts, observed, (metadata, pair.Source, pair.Target), (prior, proof), id, settled.Revision, token);
                await VerifyCreationAsync(pair, id, settled, token);
            }

            private sealed record LostSeal(string Voter, byte[] Image, HandoffLogPosition? Interrupted);

            private sealed record Observation(CatalogCheckpoint View, ulong Term, string Expected, LostSeal? Loss = null);
        }
    }
}
