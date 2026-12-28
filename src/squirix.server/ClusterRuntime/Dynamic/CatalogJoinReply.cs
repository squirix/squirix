using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>The catalog result returned over an authenticated admission session.</summary>
/// <param name="Status">The outcome of attempting admission.</param>
/// <param name="Admission">The applied receipt, when admission succeeded.</param>
/// <param name="Manifest">The identity of the accepting cluster.</param>
/// <param name="Checkpoint">The committed catalog state when newer than the caller's revision.</param>
[Immutable]
internal sealed record CatalogJoinReply(CatalogJoinStatus Status, CatalogAdmission? Admission, GenesisManifest? Manifest, byte[]? Checkpoint = null)
{
    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal string? Agreement { get; init; }

    [JsonInclude]
    internal ImmutableArray<CatalogNodeIdentity> Referrals { get; init; } = [];

    internal static CatalogJoinReply Redirect(GenesisManifest manifest, CatalogCheckpoint current)
    {
        var reply = new CatalogJoinReply(CatalogJoinStatus.Unavailable, null, manifest)
        {
            Agreement = manifest.Version == GenesisManifest.RangeVersion ? Convert.ToHexString(CatalogJoinRequest.GetAgreement(manifest.ClusterId)) : null,
        };
        if (current.MetadataVoting is not { } voting || current.Membership is not { } membership)
            return reply;

        var voters = ImmutableArray.CreateBuilder<CatalogNodeIdentity>(voting.Voters.Length);
        foreach (var id in voting.Voters)
        {
            if (membership.FindNode(id) is not { } node)
                return reply;

            voters.Add(node);
        }

        return reply with { Referrals = voters.MoveToImmutable() };
    }

    internal bool Matches(CatalogJoinRequest request) =>
        Manifest is { Version: GenesisManifest.CurrentVersion or GenesisManifest.RangeVersion, Voters.IsDefault: false } manifest &&
        request.Matches(manifest.ClusterId, manifest.Version == GenesisManifest.RangeVersion, manifest.DataReplicaCount) &&
        string.Equals(Agreement, request.Agreement, StringComparison.Ordinal);
}
