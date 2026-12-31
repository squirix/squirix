using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Startup repair of journal segment headers restores or rewrites only provably safe headers and fails loudly otherwise.</summary>
[Immutable]
public sealed class JournalStartupHeaderRepairTests : JournalStartupRepairTestBase
{
    /// <summary>A segment header cannot be restored when the first block is damaged too; startup fails and the file is untouched.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task DamagedHeaderWithDamagedFirstBlockThrows(int segmentIndex, CancellationToken cancellationToken)
    {
        var block = BuildBlock(segmentIndex, 1UL, "a");
        block[^1] ^= 0xFF;
        var original = Concat(BadHeader(), block, BuildBlock(segmentIndex, 2UL, "b"));
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);

        var ex = Repair();

        _ = await Assert.That(ex.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>A damaged magic in front of intact blocks is restored in place without discarding any block.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task DamagedMagicIsRestoredKeepingBlocks(int segmentIndex, CancellationToken cancellationToken)
    {
        var blocks = Concat(BuildBlock(segmentIndex, 1UL, "a"), BuildBlock(segmentIndex, 2UL, "b"));
        var path = await WriteSegmentFileAsync(segmentIndex, Concat(BadHeader(), blocks), cancellationToken);

        var repairs = Prepare();

        var after = await File.ReadAllBytesAsync(path, cancellationToken);
        _ = await Assert.That(after.AsSpan().SequenceEqual(Concat(GoodHeader(), blocks))).IsTrue();
        _ = await Assert.That(IsSingleRepair(repairs, path, JournalRepairKind.HeaderRestored, after.Length, 0)).IsTrue();
        _ = await Assert.That(CountRecords(segmentIndex)).IsEqualTo(2);
    }

    /// <summary>An invalid header without blocks cannot be authenticated.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task InvalidEmptyHeaderFailsWithoutRewrite(int segmentIndex, CancellationToken cancellationToken)
    {
        var original = BadHeader();
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);
        var error = Repair();

        _ = await Assert.That(error.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>An incomplete v7 signature is truncated to an empty active file.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task ShortTornHeaderIsTruncated(int segmentIndex, CancellationToken cancellationToken)
    {
        var path = await WriteSegmentFileAsync(segmentIndex, [0x53, 0x4A], cancellationToken);

        var repairs = Prepare();

        _ = await Assert.That(await FileEqualsAsync(path, [], cancellationToken)).IsTrue();
        _ = await Assert.That(IsSingleRepair(repairs, path, JournalRepairKind.TornTailTruncated, 2, 2)).IsTrue();
    }

    /// <summary>A segment under an unsupported non-zero format version fails startup and is never rewritten.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task UnsupportedVersionThrowsWithoutRewrite(int segmentIndex, CancellationToken cancellationToken)
    {
        var header = GoodHeader();
        header[4] = 6;
        var original = Concat(header, BuildBlock(segmentIndex, 1UL, "a"));
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);

        var ex = Repair();

        _ = await Assert.That(ex.Message).Contains("Unsupported WAL segment signature or version", StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>A zero-filled file is not a valid WAL prefix.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task ZeroFilledSegmentFailsWithoutRewrite(int segmentIndex, CancellationToken cancellationToken)
    {
        var original = new byte[512];
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);
        var error = Repair();

        _ = await Assert.That(error.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }

    /// <summary>A zeroed version byte cannot prove the file is v7.</summary>
    /// <param name="segmentIndex">The active segment, either initial or after a roll.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task ZeroedVersionFailsWithoutRewrite(int segmentIndex, CancellationToken cancellationToken)
    {
        var header = GoodHeader();
        header[4] = 0;
        var original = Concat(header, BuildBlock(segmentIndex, 1UL, "a"), BuildBlock(segmentIndex, 2UL, "b"));
        var path = await WriteSegmentFileAsync(segmentIndex, original, cancellationToken);
        var error = Repair();

        _ = await Assert.That(error.Message).Contains(path, StringComparison.Ordinal);
        _ = await Assert.That(await FileEqualsAsync(path, original, cancellationToken)).IsTrue();
    }
}
