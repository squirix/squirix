using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Covers on-disk journal byte accounting for newly created segment headers.</summary>
[Immutable]
public sealed class JournalBootstrapHeaderAccountingTests : ServerUnitTestBase
{
    private static readonly byte[] SamplePayload = [1, 2, 3];

    /// <summary>First append on a fresh journal includes the segment file header in UsedBytes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FirstAppendCountsFileHeaderInUsedBytes(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-journal-header-bytes");
        var options = new PersistenceOptions
        {
            DataDir = dir,
            JournalMaxSegmentMb = 1,
            JournalMaxTotalBytesMb = 1,
        };
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);

        await journal.AppendPutDurablyUnderGateAsync(new CacheKey(ServerCacheNames.DefaultNamespace, "k"), SamplePayload, cancellationToken);

        _ = await Assert.That(journal.UsedBytes).IsGreaterThan(Convert.ToInt64(WalBlockHeader.Segment.Length));
        _ = await Assert.That(journal.UsedBytes).IsEqualTo(JournalReader.GetOnDiskSegmentStats(options.DataDir).TotalBytes);
    }
}
