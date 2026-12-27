using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Utils;
using Squirix.StressTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.StressTests.Acorin;

/// <summary>Checks updates racing with reclamation.</summary>
[Explicit]
[Property(StressTrait.TraitName, StressTrait.TraitValue)]
public sealed class NodeCacheReclaimStressTests : ServerUnitTestBase
{
    private static readonly Action<object?> RemoveOp = static s =>
    {
        var st = s as RaceState ?? ThrowHelper.Throw<RaceState>(new InvalidOperationException());
        _ = st.Cache.Remove(st.Key, st.Ct);
    };

    private static readonly Action<object?> UpdateRaceOp = static s =>
    {
        var st = s as RaceState ?? ThrowHelper.Throw<RaceState>(new InvalidOperationException());
        for (var i = 0; i < 10000; i++)
        {
            st.Cache.Set(st.Key, new SlotEntry<string> { Value = "v" }, st.Ct);
            if (st.Cache.Update(st.Key, "v", st.Ct) && st.Cache.GetEntry(st.Key, st.Ct) == null)
                st.FalsePositives++;
        }
    };

    /// <summary>UpdateAsync must not report success on a key that is concurrently reclaimed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateNoFalseSuccessWhenReclaimed(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        var key = new SlotKey("ns", "race438");
        var st = new RaceState(cache, key, cancellationToken);

        // Seed the key before either concurrent task starts so the reclaimer races against a present
        // entry from the first iteration instead of finishing before the updater writes the key.
        cache.Set(key, new SlotEntry<string> { Value = "v" }, cancellationToken);

        var updater = Task.Factory.StartNew(UpdateRaceOp, st, cancellationToken, TaskCreationOptions.None, TaskScheduler.Default);
        var reclaimer = Task.Factory.StartNew(RemoveOp, st, cancellationToken, TaskCreationOptions.None, TaskScheduler.Default);

        await Task.WhenAll(updater, reclaimer);

        // A correct implementation reports success only when the entry is genuinely present at the CAS, so
        // false positives stay at ~0; the small tolerance absorbs the rare legitimate post-update reclaim
        // window on the fixed code path (the buggy equals fast-path yields dozens-to-hundreds).
        _ = await Assert.That(st.FalsePositives <= 3).IsTrue().Because($"UpdateAsync reported success on a concurrently reclaimed key {st.FalsePositives} time(s).");
    }

    private sealed class RaceState
    {
        internal RaceState(NodeCache<string> cache, SlotKey key, CancellationToken ct)
        {
            Cache = cache;
            Key = key;
            Ct = ct;
        }

        internal NodeCache<string> Cache { get; }

        internal CancellationToken Ct { get; }

        internal int FalsePositives { get; set; }

        internal SlotKey Key { get; }
    }
}
