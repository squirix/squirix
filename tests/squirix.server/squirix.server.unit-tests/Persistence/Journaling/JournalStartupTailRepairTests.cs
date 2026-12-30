using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Startup repair cuts only a provable torn tail and fails loudly on every other block damage.</summary>
[Immutable]
public sealed class JournalStartupTailRepairTests : JournalStartupRepairTestBase
{
    /// <summary>A checksum mismatch followed by a non-zero byte beyond its extent fails startup and leaves the file untouched.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task BadChecksumFollowedByDataThrows(int segmentIndex, CancellationToken cancellationToken)
    {
        var torn = BuildBlock(segmentIndex, 2UL, "b");
        torn[^(sizeof(ulong) + 1)] ^= 0xFF;
        byte[] trailing = [0, 0, 1, 0];
        var original = Concat(GoodHeader(), BuildBlock(segmentIndex, 1UL, "a"), torn, trailing);
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);

        var ex = Repair();

        _ = await Assert.That(ex.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>A completed block with a bad checksum fails even before trailing zeros.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task BadChecksumThenZerosFails(int segmentIndex, CancellationToken cancellationToken)
    {
        var corrupt = BuildBlock(segmentIndex, 2UL, "b");
        corrupt[^(sizeof(ulong) + 1)] ^= 0xFF;
        var original = Concat(GoodHeader(), BuildBlock(segmentIndex, 1UL, "a"), corrupt, new byte[32]);
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);
        var error = Repair();

        _ = await Assert.That(error.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>A corrupt block in the middle of the segment fails startup instead of discarding the valid blocks after it.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task MiddleCorruptBlockThrows(int segmentIndex, CancellationToken cancellationToken)
    {
        var corrupt = BuildBlock(segmentIndex, 2UL, "b");
        corrupt[^(sizeof(ulong) + 1)] ^= 0xFF;
        var original = Concat(GoodHeader(), BuildBlock(segmentIndex, 1UL, "a"), corrupt, BuildBlock(segmentIndex, 3UL, "c"));
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);

        var ex = Repair();

        _ = await Assert.That(ex.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>An oversized declared length followed by non-zero data fails startup and leaves the file untouched.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task OversizedLengthFollowedByDataThrows(int segmentIndex, CancellationToken cancellationToken)
    {
        var original = Concat(GoodHeader(), BuildBlock(segmentIndex, 1UL, "a"), OversizedLength(segmentIndex), BuildBlock(segmentIndex, 2UL, "b"));
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);

        var ex = Repair();

        _ = await Assert.That(ex.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>An impossible block length is corruption even before trailing zeros.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task OversizedLengthThenZerosFails(int segmentIndex, CancellationToken cancellationToken)
    {
        var original = Concat(GoodHeader(), BuildBlock(segmentIndex, 1UL, "a"), OversizedLength(segmentIndex), new byte[16]);
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);
        var error = Repair();

        _ = await Assert.That(error.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>A last block cut inside its length field, payload or checksum is truncated and earlier blocks stay intact.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="keptBytesOfLastBlock">How many bytes of the last block survive.</param>
    /// <param name="dropFromEnd">Whether the count is measured from the end of the last block instead of its start.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1, 2, false)]
    [Arguments(1, 6, false)]
    [Arguments(1, 32, false)]
    [Arguments(1, 2, true)]
    [Arguments(2, 2, false)]
    [Arguments(2, 6, false)]
    [Arguments(2, 32, false)]
    [Arguments(2, 2, true)]
    public async Task TornLastBlockIsTruncated(int segmentIndex, int keptBytesOfLastBlock, bool dropFromEnd, CancellationToken cancellationToken)
    {
        var first = BuildBlock(segmentIndex, 1UL, "a");
        var last = BuildBlock(segmentIndex, 2UL, "b");
        var kept = dropFromEnd ? last.Length - keptBytesOfLastBlock : keptBytesOfLastBlock;
        var path = await WriteSegmentFileAsync(segmentIndex, Concat(GoodHeader(), first, last[..kept]), cancellationToken);

        var repairs = Prepare();

        _ = await Assert.That(await FileEqualsAsync(path, Concat(GoodHeader(), first), cancellationToken)).IsTrue();
        _ = await Assert.That(IsSingleRepair(repairs, path, JournalRepairKind.TornTailTruncated, GoodHeader().Length + first.Length + kept, kept)).IsTrue();
        _ = await Assert.That(CountRecords(segmentIndex)).IsEqualTo(1);
    }
}
