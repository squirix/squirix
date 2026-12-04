using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Numerics;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Replication;

/// <summary>A durable membership entry with the member identities referenced by its voter masks.</summary>
[Immutable]
internal sealed class ReplicaVotingRecord
{
    internal const int MaximumNodeIdLength = 128;

    internal ReplicaVotingRecord(ulong index, ulong term, ImmutableArray<string> members, in ReplicaVotingConfiguration voting)
    {
        ArgumentOutOfRangeException.ThrowIfZero(index);
        ArgumentOutOfRangeException.ThrowIfZero(term);
        if (members.IsDefaultOrEmpty || members.Length != voting.SlotCount)
            throw new ArgumentException("Configuration does not match the member identity table.", nameof(members));

        var identifiers = new HashSet<string>(StringComparer.Ordinal);
        foreach (var member in members)
        {
            if (!IsValidMember(member) || !identifiers.Add(member))
                throw new ArgumentException("Member identities must be valid and distinct.", nameof(members));
        }

        Index = index;
        Term = term;
        Members = members;
        Voting = voting;
    }

    internal ulong Index { get; }

    internal ulong Term { get; }

    internal ImmutableArray<string> Members { get; }

    internal ReplicaVotingConfiguration Voting { get; }

    internal bool IsJoint => Voting.OldVoters != Voting.NewVoters;

    internal static bool Matches(ReplicaVotingRecord? expected, ReplicaVotingRecord? received) =>
        expected == null ? received == null : received != null && expected.SameConfiguration(received);

    internal bool IsAtOrBefore(ulong index, ulong term) => Index <= index && Term <= term && (Index != index || Term == term);

    internal bool CanVote(string node) => HasIdentity(Voting.Voters, node);

    internal bool CanVoteInNewConfiguration(string node) => HasIdentity(Voting.NewVoters, node);

    internal bool Follows(ReplicaVotingRecord? previous, ulong commitIndex) =>
        previous == null
            ? Index == 1 && !IsJoint
            : previous.Index <= commitIndex && previous.Index < Index && previous.Term <= Term &&
              previous.IsJoint != IsJoint && SameVoterSet(previous, previous.Voting.NewVoters, Voting.OldVoters);

    internal bool ConflictsWith(ReplicaVotingRecord proposed, ulong commitIndex) =>
        Index == proposed.Index && (Term == proposed.Term || Index <= commitIndex) && !SameConfiguration(proposed);

    internal bool SameConfiguration(ReplicaVotingRecord other) =>
        Index == other.Index && Term == other.Term && Voting == other.Voting && Members.AsSpan().SequenceEqual(other.Members.AsSpan());

    private static bool IsValidMember(string? member)
    {
        if (string.IsNullOrWhiteSpace(member) || member.Length > MaximumNodeIdLength)
            return false;

        foreach (var character in member)
        {
            if (char.IsControl(character))
                return false;
        }

        return true;
    }

    private bool SameVoterSet(ReplicaVotingRecord other, ulong otherVoters, ulong voters)
    {
        if (BitOperations.PopCount(voters) != BitOperations.PopCount(otherVoters))
            return false;

        for (var remaining = voters; remaining != 0; remaining &= remaining - 1)
        {
            var id = Members[BitOperations.TrailingZeroCount(remaining)];
            if (!other.HasIdentity(otherVoters, id))
                return false;
        }

        return true;
    }

    private bool HasIdentity(ulong voters, string id)
    {
        for (var remaining = voters; remaining != 0; remaining &= remaining - 1)
        {
            if (string.Equals(Members[BitOperations.TrailingZeroCount(remaining)], id, StringComparison.Ordinal))
                return true;
        }

        return false;
    }
}
