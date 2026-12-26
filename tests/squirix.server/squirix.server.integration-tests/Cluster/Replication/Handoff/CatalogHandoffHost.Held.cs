using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed record Qualification(bool Merged, string Role, string File, ReplicaNetworkFaults Faults);

    internal static class HeldRanges
    {
        internal static Task RunAsync(int replicas, bool merged, string role, CancellationToken token)
        {
            var geometry = merged ? "merged" : "child";
            var run = new Qualification(merged, role, $"held-rf{replicas}-{geometry}-{role}.jsonl", new ReplicaNetworkFaults { IncludeTransferLinks = true });
            return ParallelSlots.Runner.RunClusterAsync(replicas, false, false, ParallelSchedule.Slots, run, token);
        }
    }

    internal sealed partial class ParallelSlots
    {
        private sealed class HeldElection
        {
            private readonly Qualification _qualification;
            private readonly ParallelSlots _scenario;

            internal HeldElection(ParallelSlots scenario)
            {
                _scenario = scenario;
                ArgumentNullException.ThrowIfNull(scenario._qualification);
                _qualification = scenario._qualification;
            }

            internal static async Task VerifyCheckpointAsync(Authority target, ParallelBatch held, CancellationToken token)
            {
                var services = target.App.Services;
                var view = services.Require<CatalogHostState>().Current!;
                var proof = await Assert.That(RangeHandoffProof.Find(view, held.Intent)).IsNotNull();
                var applied = await Assert.That(proof.Applied).IsNotNull();
                var logs = services.Require<ReplicaGroupRegistry>();
                _ = await Assert.That(logs.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
                var status = await log!.GetStatusAsync(token);
                _ = await Assert.That(status.LastAppliedIndex).IsGreaterThanOrEqualTo(applied.Index);
            }

            internal async Task<Authority> QualifyHeldAsync(
                (ServerApplication App, Uri Address)[] hosts,
                Authority metadata,
                (Authority Source, Authority Target) pair,
                ParallelBatch held,
                Keys[] keys,
                SlotRangeTrace model,
                CancellationToken token)
            {
                var before = metadata.App.Services.Require<CatalogHostState>().Current!;
                var intent = held.Intent;
                var reservation = Batch.Active(before, intent.Parent);
                _ = await Assert.That(reservation!.Change.Attempt).IsEqualTo(intent.Attempt);
                _ = await Assert.That(reservation.Reservation).IsEqualTo(held.ClaimIndex);
                Authority[] previous = [pair.Source, pair.Target, metadata];
                using (var cut = CutLeaders(previous))
                {
                    var current = await ObserveElectionsAsync(hosts, previous, cut, token);
                    await WaitForCatalogAsync(current[2], before.Revision, token);
                    var view = current[2].App.Services.Require<CatalogHostState>().Current!;
                    var claim = Batch.Active(view, intent.Parent);
                    _ = await Assert.That(claim!.Change.SameAs(reservation.Change)).IsTrue();
                    _ = await Assert.That(claim.Reservation).IsEqualTo(held.ClaimIndex);
                    _ = await Assert.That(claim.Decision).IsEqualTo(reservation.Decision);
                    _ = await Assert.That(RangeDecisionLedger.Configuration(view, intent.Parent.Owner)).IsEqualTo(intent.SourceConfiguration);
                    _ = await Assert.That(RangeDecisionLedger.Configuration(view, intent.Target)).IsEqualTo(intent.TargetConfiguration);
                    foreach (var leader in current)
                    {
                        var authorized = leader.App.Services.Require<ReplicaGroupCommitters>().FindAuthorized(leader.Committer.GroupId);
                        _ = await Assert.That(authorized?.Tenure?.Term).IsEqualTo(leader.Term);
                    }

                    await _scenario.EvidenceAsync(current[2], "held-election-" + _qualification.Role, keys, model, token);
                }

                var groups = (intent.Parent.Owner.ToString("N"), intent.Target.ToString("N"));
                var recovered = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(recovered, before.Revision, token);
                await CursorWire.VerifyFencedAsync(recovered, intent.Parent.Epoch, ProbeKeys(keys[0]), keys[0].History, token);
                await VerifyActiveAsync(recovered, keys[1], intent.Parent.Epoch, "target-ack", token);
                await CursorWire.ReadAsync(recovered.Source, keys[2].Route.Epoch, Values(keys[2], "control-ack"), keys[2].History, token);
                return await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            }

            private ReplicaNetworkFaults.LeaderCut CutLeaders(Authority[] previous)
            {
                var selected = new List<(string Group, string Node)>();
                for (var i = 0; i < previous.Length; i++)
                {
                    var leader = previous[i];
                    if (Selected(i))
                        selected.Add((leader.Committer.GroupId, leader.App.Services.Require<CatalogHostState>().LocalNodeId));
                }

                return _qualification.Faults.IsolateLeaders([.. selected]);
            }

            private async Task<Authority[]> ObserveElectionsAsync(
                (ServerApplication App, Uri Address)[] hosts,
                Authority[] previous,
                ReplicaNetworkFaults.LeaderCut cut,
                CancellationToken token)
            {
                var current = new Authority[previous.Length];
                for (var i = 0; i < previous.Length; i++)
                {
                    var old = previous[i];
                    var group = old.Committer.GroupId;
                    var replaced = Selected(i);
                    var next = await FindLeaderAsync(hosts, group, replaced ? old.App : null, token, TimeSpan.FromSeconds(35));
                    current[i] = next;
                    if (replaced)
                    {
                        var (outbound, inbound) = cut.Rejections(group);
                        _ = await Assert.That(outbound + inbound).IsGreaterThan(0L);
                        _ = await Assert.That(next.Term).IsGreaterThan(old.Term);
                        await _scenario.PersistElectionAsync(old, next, token);
                    }
                    else
                    {
                        _ = await Assert.That(next.Term).IsEqualTo(old.Term);
                        _ = await Assert.That(next.Address).IsEqualTo(old.Address);
                    }
                }

                return current;
            }

            private bool Selected(int index) => _qualification.Role switch
            {
                "source" => index == 0,
                "target" => index == 1,
                "catalog" => index == 2,
                "together" => true,
                _ => throw new InvalidOperationException("Unknown election role."),
            };
        }
    }
}
