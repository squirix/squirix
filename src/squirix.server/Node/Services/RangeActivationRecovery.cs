using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Protects the replay boundary of an activated range under the group driver lease.</summary>
internal sealed class RangeActivationRecovery
{
    internal ulong Pending { get; set; }

    internal Func<string, ulong, CancellationToken, Task>? PersistAsync { private get; set; }

    internal static bool MatchesWrite(IReadOnlyList<FollowerLogEntry> entries, ulong index, CacheKey key, Guid cluster, Guid target)
    {
        if (entries.Count != 1 || entries[0].LogIndex != index || !RangeMutationCodec.HasMarker(entries[0].PayloadSpan))
            return false;

        var entry = entries[0];
        var mutation = RangeMutationCodec.Read(entry.Payload, new HandoffLogPosition(entry.LogIndex, entry.Term), out var authority);
        return authority.Cluster == cluster && authority.Route.Owner == target && string.Equals(mutation.CacheName, key.Namespace, StringComparison.Ordinal) &&
               string.Equals(WireReader.Utf8.GetString(mutation.KeyPayload.Span), key.Key, StringComparison.Ordinal) &&
               ReplicaCacheApplier.ResolveEffect(in mutation) == ReplicaEffectKind.Upsert;
    }

    internal static async ValueTask RequireReplayBoundaryAsync(
        RangeTransferPayload payload,
        CacheKey key,
        RangeTransferRecord activation,
        IFollowerLog log,
        ulong through,
        CancellationToken token)
    {
        // A matching tail can justify waiting, never applying or skipping an effect.
        var id = activation.Identity;
        if (payload.CurrentOrigin(key) is not { } origin || origin.Group != id.Target || origin.Index <= through ||
            !string.Equals(log.GroupId, id.Target.ToString("N"), StringComparison.Ordinal))
            return;

        var read = await log.ReadEntriesAsync(origin.Index, 1, token).ConfigureAwait(false);
        if (read.Retained && MatchesWrite(read.Entries, origin.Index, key, id.Cluster, id.Target))
        {
            throw new ReplicaUnseededException(
                $"Range activation {activation.Position.Index} awaits replay through {origin.Index} in group {id.Target:N}, currently at {through}.");
        }
    }

    internal async ValueTask CheckpointAsync(string groupId, ulong appliedIndex, CancellationToken token)
    {
        // A newer cache frame can survive a crash even if the leader deferred its commit
        // checkpoint. First make the activation a durable base for the next recovery.
        var index = Pending;
        if (index == 0)
            return;

        if (index > appliedIndex || PersistAsync is not { } persist)
            throw new ReplicaUnseededException("The target activation has no applied checkpoint provider.");

        await persist(groupId, index, token).ConfigureAwait(false);
        Pending = 0;
    }
}
