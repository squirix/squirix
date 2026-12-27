using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Locks the journal and peer tags to the original range protocol bytes.</summary>
public sealed class RangeRecordTagsTests
{
    /// <summary>Every defined tag maps in both directions, independently of declaration order.</summary>
    [Test]
    public async Task PreservesParticipantTags()
    {
        RangeTransferStep[] transfer =
        [
            RangeTransferStep.Freeze,
            RangeTransferStep.Chunk,
            RangeTransferStep.Seal,
            RangeTransferStep.Activate,
            RangeTransferStep.Publish,
            RangeTransferStep.Retire,
            RangeTransferStep.Abort,
            RangeTransferStep.ReleaseFence,
        ];
        RangeGeometryStep[] geometry =
        [
            RangeGeometryStep.Fence,
            RangeGeometryStep.Apply,
            RangeGeometryStep.Release,
            RangeGeometryStep.Abort,
        ];

        for (var i = 0; i < transfer.Length; i++)
        {
            var tag = byte.CreateChecked(i + 1);
            _ = await Assert.That(RangeRecordTags.Encode(transfer[i])).IsEqualTo(tag);
            _ = await Assert.That(RangeRecordTags.ReadTransfer(tag)).IsEqualTo(transfer[i]);
        }

        for (var i = 0; i < geometry.Length; i++)
        {
            var tag = byte.CreateChecked(i + 1);
            _ = await Assert.That(RangeRecordTags.Encode(geometry[i])).IsEqualTo(tag);
            _ = await Assert.That(RangeRecordTags.ReadGeometry(tag)).IsEqualTo(geometry[i]);
        }
    }

    /// <summary>Reserved and out-of-range tags cannot become participant operations.</summary>
    [Test]
    public async Task RejectsUndefinedTags()
    {
        _ = await Assert.That(static () => RangeRecordTags.ReadTransfer(0)).Throws<InvalidDataException>();
        _ = await Assert.That(static () => RangeRecordTags.ReadTransfer(9)).Throws<InvalidDataException>();
        _ = await Assert.That(static () => RangeRecordTags.ReadGeometry(0)).Throws<InvalidDataException>();
        _ = await Assert.That(static () => RangeRecordTags.ReadGeometry(5)).Throws<InvalidDataException>();
    }
}
