using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Logical occupancy follows ordered effects. Wall time alone never releases a unit.</summary>
internal static class RangeCharges
{
    internal static CacheKey? Select(
        RangeGroupImage image, CacheKey key, Func<CacheKey, string, (bool Exists, CacheKey? Victim)>? inspect)
    {
        if (inspect != null && image.Quota is not { Limit: > 0 })
            throw ServerOpContract.SlotTransferInProgress();
        if (image.Quota is not { Limit: > 0 } quota)
            return null;

        var scope = quota.Materialize(image, key.Namespace);
        var grant = scope.Grants[IndexOf(scope, key.Namespace)];
        if (inspect == null)
            throw ServerOpContract.SlotTransferInProgress();

        var (exists, victim) = inspect(key, image.Group.ToString("N"));
        if (grant.Keys.Contains(key.Key) != exists)
            throw ServerOpContract.SlotTransferInProgress();
        if (exists || grant.Charged < grant.Effective)
            return null;

        if (victim is not { } target || target.Namespace != key.Namespace || !grant.Keys.Contains(target.Key))
            throw Exhausted(grant.Charged == quota.Limit);
        return target;
    }

    internal static RangeGroupImage Apply(RangeGroupImage image, in ReplicaLogRecord record, ReplicaEffectKind effect)
    {
        if (image.Quota is not { } quota)
            return image;

        image = quota.Materialize(image, record.CacheName);
        if (quota.Limit == 0 || effect is ReplicaEffectKind.Unchanged or ReplicaEffectKind.NoCacheEffect)
            return image;

        var index = IndexOf(image, record.CacheName);
        var grant = image.Grants[index];
        var keys = grant.Keys;
        var key = WireReader.Utf8.GetString(record.KeyPayload.Span);
        switch (effect)
        {
            case ReplicaEffectKind.Upsert:
                if (record.EvictedKey is { } victim)
                {
                    if (keys.Contains(key) || !keys.Contains(victim) || grant.Charged != grant.Effective)
                        throw new InvalidDataException("A committed capacity victim does not match the grant.");
                    keys = keys.Remove(victim);
                }

                keys = keys.Add(key);
                break;
            case ReplicaEffectKind.Delete:
                keys = keys.Remove(key);
                break;
            case ReplicaEffectKind.DeleteMany:
                foreach (var member in ReplicaAtomicRemove.ReadKeys(in record))
                    keys = keys.Remove(member);
                break;
            default:
                throw new InvalidDataException("Unsupported range capacity effect.");
        }

        if (keys == grant.Keys)
            return image;

        var charged = checked(grant.Charged + (keys.Count - grant.Keys.Count));
        if (charged < 0 || charged > grant.Effective)
            throw new InvalidDataException("A committed mutation exceeds its namespace grant.");
        var updated = (RangeGrantState[])image.Grants.Clone();
        updated[index] = grant with { Charged = charged, Keys = keys };
        return image with { Grants = updated };
    }

    private static int IndexOf(RangeGroupImage image, string cache)
    {
        for (var i = 0; i < image.Grants.Length; i++)
            if (image.Grants[i].Cache == cache)
                return i;

        throw new InvalidDataException("Missing namespace grant.");
    }

    // A full local share is not proof that other groups have no spare capacity.
    private static ServerCallException Exhausted(bool provenFull) =>
        new(FrameStatus.ResourceExhausted, provenFull ? "range_namespace_capacity_exhausted" : "range_namespace_grant_exhausted")
        {
            RefusedBeforeAppend = true,
        };
}
