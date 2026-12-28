using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;

namespace Squirix.Server.UnitTests.Support;

/// <summary>A voter set that answers by a script across rounds, and a leadership that records what the election driver asked of it.</summary>
internal static class ElectionTestDoubles
{
    /// <summary>The election timing of the driver tests: no jitter unless a test asks for it.</summary>
    internal static readonly ElectionTimerOptions Options = new()
    {
        ElectionTimeout = TimeSpan.FromMilliseconds(500),
        HeartbeatInterval = TimeSpan.FromMilliseconds(100),
        MaxJitter = TimeSpan.Zero,
        VoteRpcTimeout = TimeSpan.FromMilliseconds(250),
        JitterSeed = 11UL,
    };

    private static readonly byte[] Fingerprint = [9, 8, 7];

    /// <summary>Creates a driver for a group over a real log on a temp directory.</summary>
    /// <param name="scope">The driver parts.</param>
    /// <param name="members">The members in slot order; this node is <c language="text">n1</c>.</param>
    /// <returns>The driver.</returns>
    internal static ReplicaGroupElection CreateElection(ElectionScope scope, string[] members) => new(
        scope.State,
        scope.Log,
        scope.Votes,
        scope.Leadership,
        members,
        new ReplicaRpcHeader(scope.GroupId, Fingerprint, 1UL, 0UL, string.Empty, "n1"));

    /// <summary>Opens the parts of a driver for a group.</summary>
    /// <param name="groupId">The group.</param>
    /// <param name="replicaCount">The number of members.</param>
    /// <param name="votes">The voters.</param>
    /// <param name="options">The election timing; <see cref="Options" /> unless set.</param>
    /// <param name="seeded">Whether the copy is complete; otherwise it stays unseeded, as on a fresh disk.</param>
    /// <param name="assessed">Whether the apply loop already looked at the group; otherwise the node waits for it before it campaigns.</param>
    /// <param name="preference">The preferred catalog voter and whether the first tenure can transfer to it.</param>
    /// <returns>The opened scope.</returns>
    internal static async Task<ElectionScope> OpenAsync(
        string groupId,
        int replicaCount,
        IReplicaVoteGateway votes,
        ElectionTimerOptions? options = null,
        bool seeded = true,
        bool assessed = true,
        (string Voter, bool Restore)? preference = null)
    {
        var dir = new TempDirectory("squirix-election-driver");
        FollowerLog? log = null;
        try
        {
            log = new FollowerLog(
                dir,
                groupId,
                GroupComposition.Create(groupId),
                NullLogger<FollowerLog>.Instance,
                new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, LocalNodeId = "n1" });
            if (seeded)
                await log.OpenSeededAsync(CancellationToken.None);
            else
                await log.OpenAsync(CancellationToken.None);

            var time = new FakeTimeProvider();
            var state = new ReplicaGroupState(replicaCount, options ?? Options, time)
            {
                PreferredInitialLeader = preference?.Voter,
                RestoreStartupPreference = preference?.Restore == true,
            };
            if (assessed)
                state.ApplyBlock.Assess();

            var scope = new ElectionScope(groupId, dir, log, time, state, votes, new RecordingLeadership(state));
            log = null;
            return scope;
        }
        finally
        {
            if (log != null)
                await log.DisposeAsync();
        }
    }

    /// <summary>The parts of one driver under test.</summary>
    /// <param name="GroupId">The group.</param>
    /// <param name="Dir">The directory of the log.</param>
    /// <param name="Log">The group log.</param>
    /// <param name="Time">The fake clock.</param>
    /// <param name="State">The election state.</param>
    /// <param name="Votes">The voters.</param>
    /// <param name="Leadership">The recording leadership.</param>
    internal sealed record ElectionScope(
        string GroupId,
        TempDirectory Dir,
        FollowerLog Log,
        FakeTimeProvider Time,
        ReplicaGroupState State,
        IReplicaVoteGateway Votes,
        RecordingLeadership Leadership) : IAsyncDisposable
    {
        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            await Log.DisposeAsync();
            Dir.Dispose();
        }
    }

    /// <summary>One vote call a voter received.</summary>
    /// <param name="NodeId">The voter.</param>
    /// <param name="PreVote">Whether it was a pre-vote.</param>
    /// <param name="Term">The proposed or candidate term.</param>
    /// <param name="LastLogIndex">The last index of the candidate log.</param>
    /// <param name="LastLogTerm">The term of that index.</param>
    [Immutable]
    internal sealed record VoteCall(string NodeId, bool PreVote, ulong Term, ulong LastLogIndex, ulong LastLogTerm);

    /// <summary>A leadership that answers promotions and retirements from queues and records every call with the authority it saw.</summary>
    [ThreadSafe]
    internal sealed class RecordingLeadership : IReplicaLeadership
    {
        private readonly List<string> _calls = [];
        private readonly Queue<bool> _promotions = new();
        private readonly Queue<bool> _retirements = new();
        private readonly ReplicaGroupState _state;
        private readonly Lock _sync = new();

        /// <summary>Initializes a new instance of the <see cref="RecordingLeadership" /> class.</summary>
        /// <param name="state">The election state whose authority each call records.</param>
        internal RecordingLeadership(ReplicaGroupState state)
        {
            _state = state;
            MatchIndexes = new ulong[state.ReplicaCount];
        }

        /// <summary>Gets or sets the append progress the leadership reports; healthy unless set.</summary>
        internal ReplicaAppendProgress Appends { get; set; }

        /// <summary>Gets the calls so far, comma-separated: <c language="text">promote:term</c>, <c language="text">retire:authority</c>, <c language="text">heartbeat</c>.</summary>
        internal string Calls
        {
            get
            {
                lock (_sync)
                    return string.Join(',', _calls);
            }
        }

        /// <summary>Gets or sets what the next promotion does before it answers, such as advancing the fake clock; it runs once.</summary>
        internal Action? DuringNextPromotion { get; set; }

        internal Action? DuringRetirement { get; set; }

        internal ulong[] MatchIndexes { get; }

        /// <summary>Gets or sets the apply progress the leadership reports; caught up unless set.</summary>
        internal ReplicaApplyProgress Progress { get; set; }

        /// <summary>Gets or sets a value indicating whether every promotion answers that its entry is not committed yet, whatever the queue holds.</summary>
        internal bool PromotionsPending { get; set; }

        /// <summary>Gets or sets the answer a retirement waits for, as a retirement stuck behind a hung apply does; none unless set.</summary>
        internal TaskCompletionSource<bool>? RetireHold { get; set; }

        /// <inheritdoc />
        public ReplicaAppendProgress AppendProgress(string groupId) => Appends;

        /// <inheritdoc />
        public ReplicaApplyProgress ApplyProgress(string groupId) => Progress;

        public Task<bool> FenceTransferAsync(
            string groupId,
            ulong term,
            CancellationToken cancellationToken,
            (ReplicaVotingRecord Voting, int Slot)? startup = null,
            RangeVoluntaryTransfer? voluntary = null)
        {
            if (startup is not { } candidate)
                return RetireAsync(groupId, cancellationToken).WaitAsync(cancellationToken);

            var ready = MatchIndexes[candidate.Slot] > candidate.Voting.Index;
            Record($"startup-fence:{term}:{ready}");
            return Task.FromResult(ready);
        }

        /// <inheritdoc />
        public Task HeartbeatAsync(string groupId, CancellationToken cancellationToken)
        {
            Record("heartbeat");
            return Task.CompletedTask;
        }

        public ulong? MatchIndex(string groupId, int slot) => MatchIndexes[slot];

        /// <inheritdoc />
        public Task<bool> PromoteAsync(string groupId, ulong term, CancellationToken cancellationToken)
        {
            lock (_sync)
            {
                _calls.Add($"promote:{term}");
                var during = DuringNextPromotion;
                DuringNextPromotion = null;
                during?.Invoke();
                var answer = !_promotions.TryDequeue(out var promoted) || promoted;
                return Task.FromResult(answer && !PromotionsPending);
            }
        }

        /// <inheritdoc />
        public Task<bool> RetireAsync(string groupId, CancellationToken cancellationToken)
        {
            lock (_sync)
            {
                _calls.Add($"retire:{_state.HasAuthority}");
                DuringRetirement?.Invoke();
                return RetireHold?.Task ?? Task.FromResult(!_retirements.TryDequeue(out var retired) || retired);
            }
        }

        /// <summary>Queues the answers of the next promotions; later ones answer committed.</summary>
        /// <param name="answers">The answers.</param>
        internal void AnswerPromotions(params ReadOnlySpan<bool> answers)
        {
            lock (_sync)
            {
                foreach (var answer in answers)
                    _promotions.Enqueue(answer);
            }
        }

        /// <summary>Queues the answers of the next retirements; later ones answer retired.</summary>
        /// <param name="answers">The answers.</param>
        internal void AnswerRetirements(params ReadOnlySpan<bool> answers)
        {
            lock (_sync)
            {
                foreach (var answer in answers)
                    _retirements.Enqueue(answer);
            }
        }

        private void Record(string call)
        {
            lock (_sync)
                _calls.Add(call);
        }
    }

    /// <summary>Voters that answer each call through a script; a <see langword="null" /> answer is a transport failure.</summary>
    [ThreadSafe]
    internal sealed class ScriptedVotes : IReplicaVoteGateway
    {
        private readonly Func<VoteCall, FollowerLogVoteResult?> _answer;
        private readonly List<VoteCall> _calls = [];
        private readonly Lock _sync = new();

        /// <summary>Initializes a new instance of the <see cref="ScriptedVotes" /> class.</summary>
        /// <param name="answer">Answers one call.</param>
        internal ScriptedVotes(Func<VoteCall, FollowerLogVoteResult?> answer)
        {
            _answer = answer;
        }

        internal Func<ReplicaRpcHeader, Task>? TransferReply { get; set; }

        internal List<string> TransferTargets { get; } = [];

        /// <inheritdoc />
        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            AnswerAsync(new VoteCall(nodeId, true, header.Term, lastLogIndex, lastLogTerm));

        /// <inheritdoc />
        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            AnswerAsync(new VoteCall(nodeId, false, header.Term, lastLogIndex, lastLogTerm));

        public Task SendTransferAsync(string target, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            TransferTargets.Add(target);
            return TransferReply?.Invoke(header) ?? Task.CompletedTask;
        }

        /// <summary>Returns the calls received so far.</summary>
        internal VoteCall[] GetCalls()
        {
            lock (_sync)
                return [.. _calls];
        }

        private Task<FollowerLogVoteResult> AnswerAsync(VoteCall call)
        {
            lock (_sync)
                _calls.Add(call);

            return _answer(call) is { } reply
                ? Task.FromResult(reply)
                : Task.FromException<FollowerLogVoteResult>(new ServerCallException(FrameStatus.Unavailable, "voter unreachable"));
        }
    }
}
