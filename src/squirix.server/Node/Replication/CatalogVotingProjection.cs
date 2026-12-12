using System;
using System.Collections.Immutable;
using System.IO;
using System.Numerics;
using System.Security.Cryptography;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Projects authenticated metadata voting records into the independently persisted catalog.</summary>
internal static class CatalogVotingProjection
{
    internal static CatalogMetadataVoting Create(ReplicaVotingRecord record)
    {
        if (BitOperations.PopCount(record.Voting.OldVoters) != GenesisManifest.MetadataVoters ||
            BitOperations.PopCount(record.Voting.NewVoters) != GenesisManifest.MetadataVoters)
            throw new InvalidDataException("The catalog requires two RF3 voter sets during replacement.");

        var remaining = record.Voting.Voters;
        var voters = ImmutableArray.CreateBuilder<string>(BitOperations.PopCount(remaining));
        while (remaining != 0)
        {
            voters.Add(record.Members[BitOperations.TrailingZeroCount(remaining)]);
            remaining &= remaining - 1;
        }

        var digest = Convert.ToHexString(SHA256.HashData(ReplicaVotingRecordCodec.Encode(record)));
        return new CatalogMetadataVoting(record.Index, record.Term, voters.MoveToImmutable(), digest);
    }

    internal static bool Matches(CatalogMetadataVoting? checkpoint, ReplicaVotingRecord? voting) =>
        voting is { Index: > 1 }
            ? checkpoint?.SameConfiguration(Create(voting)) == true
            : checkpoint == null;
}
