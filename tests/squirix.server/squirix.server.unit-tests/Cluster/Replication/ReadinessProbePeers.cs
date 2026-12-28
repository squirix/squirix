using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Cluster.Replication;

internal static class ReadinessProbePeers
{
    internal const string GroupId = "n1";

    internal static readonly byte[] Fingerprint = [9, 8, 7];

    internal static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    internal static readonly TimeSpan NeverTimeout = TimeSpan.FromHours(1);

    internal static Task<ReplicaProbeResult[]> ProbeAsync(
        ScriptedFollowers followers,
        bool[] candidates,
        int answersNeeded,
        CancellationToken cancellationToken,
        ReplicaGroupState? election = null,
        ulong term = 1UL)
    {
        var leader = new FollowerLogStatus(GroupId, Fingerprint, 1, 1, string.Empty, 3, 1, 1, 0, FollowerLogReadiness.Ready, GroupMemberState.Complete);
        var header = new ReplicaRpcHeader(GroupId, Fingerprint, 1, term, "n1", "n1");
        var members = new string[candidates.Length];
        for (var i = 0; i < members.Length; i++)
            members[i] = string.Create(CultureInfo.InvariantCulture, $"n{i + 1}");

        var budget = new ReplicaProbeBudget(NeverTimeout, answersNeeded);
        var probing = ReplicaReadinessProbe.ProbeAllAsync(followers.Gateway, (candidates, members), header, leader, budget, election, cancellationToken);

        // A regression that waits for a silent follower must fail the test instead of hanging it.
        return probing.WaitAsync(HangGuard, TimeProvider.System, CancellationToken.None);
    }

    /// <summary>Answers each follower probe as scripted: at once, with a transport fault, or never until completed or canceled.</summary>
    internal sealed class ScriptedFollowers
    {
        private readonly FollowerLogAppendResult?[] _answers = new FollowerLogAppendResult?[8];
        private readonly bool[] _faulty = new bool[8];
        private readonly TaskCompletionSource<FollowerLogAppendResult>?[] _hanging = new TaskCompletionSource<FollowerLogAppendResult>?[8];
        private readonly bool[] _thrown = new bool[8];

        internal ScriptedFollowers()
        {
            var expectations = IReplicaRpcGateway.Mock(MockBehavior.Strict);
            _ = expectations.AppendEntriesAsync(Arg.Any<string>(), Arg.Any<ReplicaRpcHeader>(), Arg.Any<FollowerBatch>(), Arg.Any<CancellationToken>())
                            .ReturnsAsync((nodeId, _, _, cancellationToken) => AppendAsync(nodeId, cancellationToken));
            Gateway = expectations.Object;
        }

        internal IReplicaRpcGateway Gateway { get; }

        internal void Answer(string nodeId, in FollowerLogAppendResult result) => _answers[SlotOf(nodeId)] = result;

        internal void Fail(string nodeId) => _faulty[SlotOf(nodeId)] = true;

        internal TaskCompletionSource<FollowerLogAppendResult> Hang(string nodeId)
        {
            var source = new TaskCompletionSource<FollowerLogAppendResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            _hanging[SlotOf(nodeId)] = source;
            return source;
        }

        internal void Throw(string nodeId) => _thrown[SlotOf(nodeId)] = true;

        private static int SlotOf(string nodeId) => nodeId[1] - '1';

        private Task<FollowerLogAppendResult> AppendAsync(string nodeId, CancellationToken cancellationToken)
        {
            var slot = SlotOf(nodeId);
            if (_answers[slot] is { } answer)
                return Task.FromResult(answer);

            if (_thrown[slot])
                return Task.FromException<FollowerLogAppendResult>(new NotSupportedException("Follower fault."));

            if (_faulty[slot])
                return Task.FromException<FollowerLogAppendResult>(new IOException("Follower unreachable."));

            var source = _hanging[slot]!;
            _ = cancellationToken.Register(() => source.TrySetCanceled(cancellationToken));
            return source.Task.WaitAsync(CancellationToken.None);
        }
    }
}
