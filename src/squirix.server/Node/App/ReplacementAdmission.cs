using System;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Checks replica replacements and reserves local growth against the live and in-flight footprint.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[ThreadSafe]
internal sealed class ReplacementAdmission<T>
{
    private readonly IAdmissionSizeEstimator<T> _estimator;
    private readonly PressureGate _gate;
    private readonly Action<long> _release;
    private long _pendingJournalGrowth;

    internal ReplacementAdmission(PressureGate gate, IAdmissionSizeEstimator<T> estimator)
    {
        _gate = gate;
        _estimator = estimator;
        _release = ReleaseJournalGrowth;
    }

    internal void Check(CacheKey key, NodeCacheEntry<T> current, NodeCacheEntry<T> replacement, Func<bool>? hasMemberPressure = null)
    {
        var growth = MemoryAdmissionJournalExtensions.ComputeNetGrowthForReplace(key, current, replacement, _estimator, out var magnitudeUnknown);
        _gate.ThrowIfMemoryGrowingWriteRejected(growth, magnitudeUnknown, AdmissionOperations.Set);
        if ((magnitudeUnknown || growth > 0) && hasMemberPressure?.Invoke() == true)
            _gate.ThrowReplicaPressureRejection(AdmissionOperations.Set);
    }

    internal JournalGrowth Claim(CacheKey key, NodeCacheEntry<T> proposed, long previousBytes, string operation)
    {
        var bytes = _estimator.EstimateBytes(key, proposed, false);
        var unknown = _estimator.HasUnknownPayloadMagnitude(proposed, false);
        var growth = Reserve(Math.Max(0, bytes - previousBytes), unknown, operation);
        return growth == 0 ? default : new JournalGrowth(_release, growth);
    }

    internal JournalGrowth ClaimReplacement(CacheKey key, NodeCacheEntry<T> current, NodeCacheEntry<T> proposed)
    {
        var growth = ReserveJournalGrowth(key, current, proposed);
        return growth == 0 ? default : new JournalGrowth(_release, growth);
    }

    internal JournalGrowth ClaimSet(CacheKey key, NodeCacheEntry<T> entry, ICacheRawReader<T> reader)
    {
        if (reader is AcorinCacheAdapter<T> adapter)
            return Claim(key, entry, adapter.ReadCharge(key), AdmissionOperations.Set);

        var current = reader.GetEntryRaw(key, CancellationToken.None);
        return current == null ? Claim(key, entry, 0, AdmissionOperations.Set) : ClaimReplacement(key, current, entry);
    }

    internal void ReleaseJournalGrowth(long growth) => _ = Interlocked.Add(ref _pendingJournalGrowth, -growth);

    internal long ReserveJournalGrowth(CacheKey key, NodeCacheEntry<T> current, NodeCacheEntry<T> replacement)
    {
        var growth = MemoryAdmissionJournalExtensions.ComputeNetGrowthForReplace(key, current, replacement, _estimator, out var magnitudeUnknown);
        return Reserve(growth, magnitudeUnknown, AdmissionOperations.Set);
    }

    private long Reserve(long growth, bool magnitudeUnknown, string operation)
    {
        if (growth == 0 && !magnitudeUnknown)
            return 0;

        // Reserve before reading live accounting. A concurrent apply charges live bytes before releasing its claim.
        var pending = Volatile.Read(ref _pendingJournalGrowth);
        while (true)
        {
            var combined = checked(pending + growth);
            var observed = Interlocked.CompareExchange(ref _pendingJournalGrowth, combined, pending);
            if (observed != pending)
            {
                pending = observed;
                continue;
            }

            try
            {
                _gate.ThrowIfMemoryGrowingWriteRejected(combined, magnitudeUnknown, operation);
                return growth;
            }
            catch
            {
                ReleaseJournalGrowth(growth);
                throw;
            }
        }
    }
}
