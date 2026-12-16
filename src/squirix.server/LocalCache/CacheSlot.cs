using System;
using System.Collections.Frozen;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Core;

namespace Squirix.Server.LocalCache;

/// <summary>Pairs a page position with its occupant’s identity so a recycled position invalidates the old handle.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
[Immutable]
internal readonly record struct CacheSlot<T>
{
    private readonly SlotPage<T> _cells;

    internal CacheSlot(SlotPage<T> cells, int slot, long identity)
    {
        _cells = cells;
        Identity = identity;
        Slot = slot;
    }

    internal int Slot { get; }

    internal long Identity { get; }

    internal bool Exists => Slot != 0;

    internal CacheKey Key => RawPayload.FullKey;

    internal EvictionNode<T>? Policy => _cells.Policy(Offset);

    internal int Hash => _cells[Offset];

    internal long Bytes
    {
        get => _cells.Charge(Offset);
        set => _cells.SetCharge(Offset, value);
    }

    internal int IndexedGeneration
    {
        get => _cells.Generation(Offset);
        set => _cells.SetGeneration(Offset, value);
    }

    internal DateTime? ExpiresUtc => _cells.Deadline(Offset);

    internal T? Value => SlotPayload<T>.Unpack(RawPayload.Value);

    internal long Version => _cells.Version(Offset);

    internal FrozenDictionary<string, string>? Tags => _cells.Tags(Offset);

    private bool IsStored => _cells.ReadIdentity(Offset) == Identity;

    private SlotPayload<T> RawPayload => _cells.ReadPayload(Offset);

    private int Offset => SlotPageBase.OffsetOf(Slot);

    internal CacheEntryRead<T> ReadLocked() => new(Value, Version, ExpiresUtc, Tags)
    {
        ReplicaOrigin = _cells.Origin(Offset),
        InheritedVersion = _cells.InheritedVersion(Offset),
    };

    internal bool MatchesPublished(in CacheLookupKey key, ref bool unsure)
    {
        var sequence = _cells.Sequence;
        var payload = RawPayload;
        Interlocked.MemoryBarrier();
        if ((sequence & 1) == 0 && _cells.Sequence == sequence && IsStored)
            return payload.Matches(in key);

        unsure = true;
        return false;
    }

    internal CacheReadOutcome Read(out CacheEntryRead<T> read)
    {
        var spinner = default(SpinWait);
        while (true)
        {
            var sequence = _cells.Sequence;
            if ((sequence & 1) == 0)
            {
                var value = RawPayload.Value;
                var version = Version;
                var expires = ExpiresUtc;
                var tags = Tags;
                var origin = _cells.Origin(Offset);
                var inheritedVersion = _cells.InheritedVersion(Offset);
                Interlocked.MemoryBarrier();

                if (_cells.Sequence == sequence)
                {
                    if (!IsStored)
                        break;

                    read = new CacheEntryRead<T>(SlotPayload<T>.Unpack(value), version, expires, tags)
                    {
                        ReplicaOrigin = origin,
                        InheritedVersion = inheritedVersion,
                    };
                    return CacheReadOutcome.Present;
                }
            }

            if (spinner.NextSpinWillYield)
                break;

            spinner.SpinOnce();
        }

        read = default;
        return CacheReadOutcome.Unsure;
    }

    internal void PrepareWrite(long version, DateTime? expires, FrozenDictionary<string, string>? tags, in ReplicaEntryOrigin origin = default, ReplicaEntryVersion? inheritedVersion = null)
    {
        _cells.PrepareVersion(version);
        _cells.PrepareOrigin(origin.IsKnown, inheritedVersion != null);
        if (expires != null || tags != null)
            _cells.PrepareMetadata(expires, tags);
    }

    internal void Write(CacheKey key, T? value, long version, DateTime? expires, FrozenDictionary<string, string>? tags, in ReplicaEntryOrigin origin = default, ReplicaEntryVersion? inheritedVersion = null)
    {
        PrepareWrite(version, expires, tags, in origin, inheritedVersion);
        var entry = new CacheEntryRead<T>(value, version, expires, tags) { ReplicaOrigin = origin, InheritedVersion = inheritedVersion };
        _cells.Write(Offset, key, in entry);
    }

    internal void SetPolicy(EvictionNode<T> policy) => _cells.SetPolicy(Offset, policy);

    internal void WriteValue(CacheKey key, T? value) => _cells.WriteValue(Offset, key, value);

    internal void WriteExpiresUtc(DateTime? expires)
    {
        _cells.PrepareMetadata(expires, null);
        _cells.WriteExpiresUtc(Offset, expires);
    }

    internal void RecordAccess()
    {
        if (Policy is { } bounded && IsStored)
            bounded.Scope.Touch(bounded);
    }

    internal void MarkRemoved()
    {
        if (IsStored)
            _cells.RetireIdentity(Offset);
        _cells.Clear(Offset);
    }
}
