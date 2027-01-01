using System;
using System.Collections.Generic;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogRemovalMatrixTests
{
    private sealed partial class RemovalRun
    {
        private static CatalogLearnerAssignment? Assignment(CatalogHostState host, CatalogLearnerPlan step)
        {
            var state = host.Current;
            if (state == null)
                return null;

            if (step.GroupId != state.ClusterId)
                return state.Groups?.FindPlacement(step.GroupId)?.Learner;

            var history = state.MetadataLearners;
            return history.IsEmpty ? null : history[^1];
        }

        private static IFollowerLog Log(ServerApplication host, string group) =>
            host.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var log) ? log : throw new InvalidOperationException("Missing voter log.");

        private static HashSet<string> OneMajority(ReplicaVotingRecord joint, bool incoming)
        {
            var voting = joint.Voting;
            var common = voting.NewVoters & voting.OldVoters;
            var side = (incoming ? voting.NewVoters : voting.OldVoters) & ~common;
            while (BitOperations.PopCount(side) < voting.OldMajority)
            {
                if (common == 0)
                    throw new InvalidOperationException("No shared voters remain.");
                side |= 1UL << BitOperations.TrailingZeroCount(common);
                common &= common - 1;
            }

            var old = BitOperations.PopCount(side & voting.OldVoters) >= voting.OldMajority;
            var next = BitOperations.PopCount(side & voting.NewVoters) >= voting.NewMajority;
            if (old == incoming || next != incoming || voting.HasQuorum(side))
                throw new InvalidOperationException("The selected partition must hold exactly one majority.");

            var nodes = new HashSet<string>(StringComparer.Ordinal);
            for (var i = 0; i < joint.Members.Length; i++)
            {
                if ((side & (1UL << i)) != 0)
                    _ = nodes.Add(joint.Members[i]);
            }

            return nodes;
        }

        private async Task ChangeVotersAsync(string group, CatalogLearnerPlan step, bool partition, CancellationToken token)
        {
            await (Observer, step).WaitUntilAsync(static s => Assignment(s.Observer, s.step)?.Plan == s.step, Progress, TimeProvider.System, token);
            var controller = await LeaderAsync(_hosts, CatalogLogCommand.GroupId, token);
            var before = (await PlacementWorker(controller).SubmitRemovalAsync(_request, token)).RemovalStatus!;
            _ = await Assert.That(before.Reason.StartsWith("LearnerCatchUp", StringComparison.Ordinal)).IsTrue();
            await AdvanceAsync(group, step, true, token);
            var joint = await ReadJointAsync(group, token);
            _ = await Assert.That(joint.CanVote(step.ReplacedNodeId) && !joint.CanVoteInNewConfiguration(step.ReplacedNodeId)).IsTrue();
            _ = await Assert.That(joint.CanVoteInNewConfiguration(step.CandidateNodeId)).IsTrue();

            // Both groups start with the founding RF. The two extra hosts are join candidates.
            var size = _ids.Length - 2;
            _ = await Assert.That((BitOperations.PopCount(joint.Voting.OldVoters), BitOperations.PopCount(joint.Voting.NewVoters))).IsEqualTo((size, size));
            TestContext.GetRequiredCurrent().Output.WriteLine($"group={group} joint={joint.Index} old={joint.Voting.OldVoters} new={joint.Voting.NewVoters} members={string.Join(',', joint.Members)}");
            if (partition)
            {
                await CheckSideAsync(group, joint, false, token);
                await CheckSideAsync(group, joint, true, token);
            }

            await AdvanceAsync(group, step, false, token);
            await (Observer, step).WaitUntilAsync(static s => Assignment(s.Observer, s.step)?.Promotion != null, Progress, TimeProvider.System, token);
            var leader = await LeaderAsync(_hosts, group, token);
            var final = (await Log(leader, group).GetStatusAsync(token)).VotingConfiguration!;
            _ = await Assert.That(final.IsJoint || final.CanVote(step.ReplacedNodeId)).IsFalse();
            _ = await Assert.That(final.CanVote(step.CandidateNodeId)).IsTrue();
            _ = await Assert.That(BitOperations.PopCount(final.Voting.Voters)).IsEqualTo(size);
            TestContext.GetRequiredCurrent().Output.WriteLine($"group={group} final={final.Index} voters={final.Voting.Voters} members={string.Join(',', final.Members)}");
        }

        private Task AdvanceAsync(string group, CatalogLearnerPlan step, bool joint, CancellationToken token)
        {
            return _hosts.WaitUntilValueAsync(
                async (hosts, stopping) =>
                {
                    var app = hosts.Find(host => Authorized(host, group) != null);
                    if (app == null || Authorized(app, group) is not { Tenure: { Authorized: true } tenure } leader)
                        return false;

                    var log = Log(app, group);
                    var voting = (await log.GetStatusAsync(stopping)).VotingConfiguration!;
                    if (voting.IsJoint == joint && voting.CanVoteInNewConfiguration(step.CandidateNodeId))
                        return true;
                    if (Assignment(Catalog(app), step) is not { } learner || learner.Plan != step)
                        return false;

                    await app.Services.Require<ReplicaStateTransfers>().SyncLearnerAsync(leader, learner, tenure.Term, stopping);
                    return false;
                },
                Progress,
                token);
        }

        private async Task<ReplicaVotingRecord> ReadJointAsync(string group, CancellationToken token)
        {
            var leader = await LeaderAsync(_hosts, group, token);
            var joint = (await Log(leader, group).GetStatusAsync(token)).VotingConfiguration!;
            _ = await Assert.That(joint.IsJoint).IsTrue();
            foreach (var host in _hosts)
            {
                if (!joint.CanVote(Catalog(host).LocalNodeId))
                    continue;
                await (Log: Log(host, group), Joint: joint).WaitUntilValueAsync(
                    static async (pair, stopping) =>
                    {
                        var status = await pair.Log.GetStatusAsync(stopping);
                        return status.CommitIndex >= pair.Joint.Index && ReplicaVotingRecord.Matches(pair.Joint, status.VotingConfiguration);
                    },
                    Progress,
                    token);
            }

            return joint;
        }

        private async Task CheckSideAsync(string group, ReplicaVotingRecord joint, bool incoming, CancellationToken token)
        {
            var voters = OneMajority(joint, incoming);
            var links = _network.AllowOnly(group, voters);
            try
            {
                await links.Ballots.Task.WaitAsync(Progress, TimeProvider.System, token);
                await (Hosts: _hosts, group).WaitUntilAsync(
                    static s =>
                    {
                        for (var i = 0; i < s.Hosts.Count; i++)
                        {
                            if (Authorized(s.Hosts[i], s.group) != null)
                                return false;
                        }

                        return true;
                    },
                    Progress,
                    TimeProvider.System,
                    token);
                var isolated = new List<ServerApplication>(voters.Count);
                for (var i = 0; i < _hosts.Count; i++)
                {
                    var host = _hosts[i];
                    if (voters.Contains(Catalog(host).LocalNodeId))
                        isolated.Add(host);
                }

                _ = await Assert.That(isolated.Count).IsEqualTo(voters.Count);
                var ceiling = 0UL;
                foreach (var host in isolated)
                    ceiling = Math.Max(ceiling, (await Log(host, group).GetStatusAsync(token)).EffectiveCommitIndex);

                foreach (var host in isolated)
                {
                    if (_writes.TryGetValue(group, out var request))
                        _ = await DynamicMinorityNativeProbe.VerifyIsolatedAsync(Address(host), null, "default", request.Key, token);
                    else
                        await VerifyCatalogRefusalAsync(host, token);
                }

                await VerifyOtherGroupAsync(group, token);
                foreach (var host in isolated)
                {
                    var status = await Log(host, group).GetStatusAsync(token);
                    _ = await Assert.That(status.EffectiveCommitIndex).IsLessThanOrEqualTo(ceiling);
                    _ = await Assert.That(ReplicaVotingRecord.Matches(joint, status.VotingConfiguration)).IsTrue();
                }

                TestContext.GetRequiredCurrent().Output.WriteLine($"group={group} incoming={incoming} isolated={string.Join(',', voters)} ceiling={ceiling}");
            }
            finally
            {
                _network.HealMajority();
            }

            _ = await LeaderAsync(_hosts, group, token);
        }

        private async Task VerifyCatalogRefusalAsync(ServerApplication app, CancellationToken token)
        {
            var isolated = await PlacementWorker(app).SubmitRemovalAsync(_request, token);
            _ = await Assert.That(isolated.Code).IsEqualTo(Squirix.Server.Clustering.CommandCode.NotCatalogLeader);
            _ = await Assert.That(Catalog(app).Current!.Membership!.Retirements.IsEmpty).IsTrue();
        }

        private async Task VerifyOtherGroupAsync(string group, CancellationToken token)
        {
            var routes = Observer.Current!.Ranges!.Routes;
            var range = string.Equals(routes[0].Owner.ToString("N"), group, StringComparison.Ordinal) ? routes[1] : routes[0];
            var app = await LeaderAsync(_hosts, range.Owner.ToString("N"), token);
            using var channel = CreateBinaryChannel(Address(app));
            await VerifyWriteAsync(new CacheWireClient(channel), KeyInRange(in range, "unaffected"), token);
        }
    }
}
