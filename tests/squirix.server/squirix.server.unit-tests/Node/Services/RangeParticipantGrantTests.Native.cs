using System;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantTests;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantGrantTests
{
    /// <summary>Checks that same leader cannot serve old direct proof after split.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SplitInvalidatesOldDirectProof()
    {
        var image = Image(Source);
        var original = new RangeServingPrefix(image);
        var first = RangePartitioner.Hash("alpha");
        var second = RangePartitioner.Hash("omega");
        var boundary = Math.Max(first, second);
        var left = new RangeRoute(Guid.NewGuid(), 0, boundary, Parent.Owner, 2);
        var right = new RangeRoute(Guid.NewGuid(), boundary, Parent.End, Parent.Owner, 2);
        var split = new RangeServingPrefix(image with { Owned = [left, right] });
        var stamp = new NativeRangeStamp(ClusterId, Parent.Id, 1, Guid.Empty, first);
        var previous = new ClusterDirectHint(Source.StorageId, Parent.Epoch, 1) { Range = stamp };
        var current = previous with { Epoch = 2, Range = stamp with { RangeId = first < second ? left.Id : right.Id } };

        _ = await Assert.That(original.Covers(ClusterId, 1, 1, 1, "cache", "alpha", previous)).IsTrue();
        _ = await Assert.That(split.Covers(ClusterId, 1, 1, 1, "cache", "alpha", previous)).IsFalse();
        _ = await Assert.That(split.Covers(ClusterId, 1, 1, 1, "cache", "alpha", current)).IsTrue();
        _ = await Assert.That(split.Covers(ClusterId, 1, 1, 1, "cache", "omega", current)).IsFalse();
        _ = await Assert.That(split.Covers(ClusterId, 1, 1, 1, "cache", "omega")).IsTrue();
    }

    /// <summary>Checks that applied prefix rejects foreign native proof even when key is local.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LocalKeyRejectsForeignNativeProof()
    {
        var prefix = new RangeServingPrefix(Image(Source));
        var stamp = new NativeRangeStamp(ClusterId, Parent.Id, 1, Guid.Empty, RangePartitioner.Hash("alpha"));
        var proof = new ClusterDirectHint(Source.StorageId, Parent.Epoch, 1) { Range = stamp };
        _ = await Assert.That(Accepts(proof)).IsTrue();
        _ = await Assert.That(Accepts(proof with { Term = 2 })).IsFalse();
        _ = await Assert.That(Accepts(proof with { Epoch = 2 })).IsFalse();
        _ = await Assert.That(Accepts(proof with { Range = null })).IsFalse();
        _ = await Assert.That(Accepts(proof with { Range = stamp with { Configuration = 2 } })).IsFalse();
        _ = await Assert.That(Accepts(proof with { Range = stamp with { Cluster = Guid.NewGuid() } })).IsFalse();
        _ = await Assert.That(Accepts(proof with { Asking = true, Range = stamp with { Attempt = Guid.NewGuid() } })).IsFalse();
        return;

        bool Accepts(ClusterDirectHint hint)
        {
            return prefix.Covers(ClusterId, 1, 1, 1, "cache", "alpha", hint);
        }
    }
}
