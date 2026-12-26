using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server;

/// <summary>Builds offline read-only replica diagnostics for the server doctor command.</summary>
[Immutable]
internal static class ReplicaDoctorReportBuilder
{
    internal static bool AppendGroupLines(
        string dataDirectory,
        IReadOnlyList<string> groupIds,
        byte[] expectedFingerprint,
        ulong expectedGeneration,
        List<string> lines,
        CancellationToken cancellationToken)
    {
        var mismatch = false;
        for (var i = 0; i < groupIds.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var groupId = groupIds[i];
            var metadataPath = GroupStoragePaths.GetMetadataPath(dataDirectory, groupId);
            if (!File.Exists(metadataPath))
            {
                lines.Add($"group '{groupId}': no durable state");
                mismatch = true;
                continue;
            }

            // The read shares the file with a running node, so the doctor also works while the node holds it open.
            GroupMetadataRead read;
            try
            {
                read = GroupMetadataStore.Read(metadataPath);
            }
            catch (FileNotFoundException)
            {
                lines.Add($"group '{groupId}': no durable state");
                mismatch = true;
                continue;
            }

            if (read.Status != GroupMetadataReadStatus.Valid)
            {
                lines.Add($"group '{groupId}': metadata UNREADABLE (checksum or format mismatch)");
                mismatch = true;
                continue;
            }

            var meta = read.Metadata;
            if (!string.Equals(meta.GroupId, groupId, StringComparison.Ordinal))
            {
                lines.Add($"group '{groupId}': metadata belongs to another group");
                mismatch = true;
                continue;
            }

            AppendGroupLine(lines, groupId, in meta, expectedFingerprint, expectedGeneration);
            if (!ReplicaTopologyMatch.MatchesFingerprint(meta.TopologyFingerprint, expectedFingerprint) ||
                !ReplicaTopologyMatch.MatchesGeneration(meta.ConfigurationGeneration, expectedGeneration))
                mismatch = true;
        }

        return mismatch;
    }

    private static void AppendGroupLine(List<string> lines, string groupId, in GroupLogMetadata meta, ReadOnlySpan<byte> expectedFingerprint, ulong expectedGeneration)
    {
        var fingerprintMatch = ReplicaTopologyMatch.MatchesFingerprint(meta.TopologyFingerprint, expectedFingerprint);
        var generationMatch = ReplicaTopologyMatch.MatchesGeneration(meta.ConfigurationGeneration, expectedGeneration);
        if (!fingerprintMatch)
            lines.Add($"group '{groupId}': stored fingerprint {Convert.ToHexString(meta.TopologyFingerprint.Span)}");
        var applyLag = meta.CommitIndex >= meta.LastAppliedIndex ? meta.CommitIndex - meta.LastAppliedIndex : 0UL;
        lines.Add(
            $"group '{groupId}': term {meta.CurrentTerm.ToString(CultureInfo.InvariantCulture)}" + $" commit {meta.CommitIndex.ToString(CultureInfo.InvariantCulture)}" +
            $" applied {meta.LastAppliedIndex.ToString(CultureInfo.InvariantCulture)}" + $" apply-lag {applyLag.ToString(CultureInfo.InvariantCulture)}" +
            $" fingerprint {(fingerprintMatch ? "match" : "MISMATCH")}" + $" generation {(generationMatch ? "match" : "MISMATCH")}" + $" member {DescribeMember(in meta)}");
    }

    /// <summary>Describes whether the copy holds the data of the group, and for an unseeded copy whether the owner offered it a place.</summary>
    /// <param name="meta">The durable metadata of the copy.</param>
    /// <returns>The words "complete", "incomplete", "unseeded offered", or "unseeded not-offered".</returns>
    /// <exception cref="ArgumentOutOfRangeException">The member state is not a named value.</exception>
    private static string DescribeMember(in GroupLogMetadata meta) => meta.MemberState switch
    {
        GroupMemberState.Complete => "complete",
        GroupMemberState.Incomplete => "incomplete",
        GroupMemberState.Unseeded => meta.BootstrapOffered ? "unseeded offered" : "unseeded not-offered",
        _ => throw new ArgumentOutOfRangeException(nameof(meta), meta.MemberState, "Unsupported group member state."),
    };
}
