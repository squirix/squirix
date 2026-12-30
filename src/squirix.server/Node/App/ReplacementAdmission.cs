using System;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Checks the memory growth of a conditional replacement against the entry selected under its conflict lease.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
[ThreadSafe]
internal sealed class ReplacementAdmission<T>
{
    private readonly IAdmissionSizeEstimator<T> _estimator;
    private readonly PressureGate _gate;
    private long _pendingJournalGrowth;

    internal ReplacementAdmission(PressureGate gate, IAdmissionSizeEstimator<T> estimator)
    {
        _gate = gate;
        _estimator = estimator;
    }

    internal void Check(CacheKey key, NodeCacheEntry<T> current, NodeCacheEntry<T> replacement, Func<bool>? hasMemberPressure = null)
    {
        var growth = MemoryAdmissionJournalExtensions.ComputeNetGrowthForReplace(key, current, replacement, _estimator, out var magnitudeUnknown);
        _gate.ThrowIfMemoryGrowingWriteRejected(growth, magnitudeUnknown, AdmissionOperations.Set);
        if ((magnitudeUnknown || growth > 0) && hasMemberPressure?.Invoke() == true)
            _gate.ThrowReplicaPressureRejection(AdmissionOperations.Set);
    }

    internal void ReleaseJournalGrowth(long growth) => _ = Interlocked.Add(ref _pendingJournalGrowth, -growth);

    internal long ReserveJournalGrowth(CacheKey key, NodeCacheEntry<T> current, NodeCacheEntry<T> replacement)
    {
        var growth = MemoryAdmissionJournalExtensions.ComputeNetGrowthForReplace(key, current, replacement, _estimator, out var magnitudeUnknown);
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
                _gate.ThrowIfMemoryGrowingWriteRejected(combined, magnitudeUnknown, AdmissionOperations.Set);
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
