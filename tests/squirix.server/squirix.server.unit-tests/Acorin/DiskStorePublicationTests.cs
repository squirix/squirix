using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks that backing publication failures preserve the active store.</summary>
public sealed class DiskStorePublicationTests
{
    /// <summary>A writeback failure leaves a previously published overflow head readable.</summary>
    [Test]
    public async Task FailedOverflowWritebackKeepsOldHead()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = new DiskStore(
                new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance),
                Path.Join(folder.FullName, "cache"),
                new DiskStore.Options(64, 0, false, true, 0, 0, 317),
                null);
            const long previous = 1L << 32;
            DiskStore.HeadTable.PublishHead(store, 0, previous);
            _ = NodeExceptionAssert.For<IOException>().Throws(
                store,
                static disk => DiskStore.HeadTable.PublishHead(disk, 0, previous + 40, static () => throw new IOException("Injected directory writeback failure.")));

            _ = await Assert.That(DiskStore.HeadTable.ReadHead(store, 0)).IsEqualTo(previous);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Store names cannot claim another store's publication files.</summary>
    /// <param name="suffix">A reserved suffix used by a backing sidecar.</param>
    [Test]
    [Arguments(".generation.pending")]
    [Arguments(".GENERATION")]
    public void RejectsSidecarNames(string suffix)
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache" + suffix);
            _ = NodeExceptionAssert.For<ArgumentException>().Throws(
                path,
                static stem =>
                {
                    using var store = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), stem, new DiskStore.Options(64, 0, false, false, 0, 0, 317), null);
                });
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A legacy sibling with a sidecar-like name keeps its files on recovery and publication.</summary>
    [Test]
    public async Task LegacySiblingKeepsItsIndex()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var location = Path.Join(folder.FullName, "cache");
            var options = new DiskStore.Options(64, 0, false, false, 0, 0, 317);
            using (var first = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), location, in options, null))
            {
                first.Set(7, "key"u8, "value"u8, 0);
                first.CheckpointHeads();
            }

            var sibling = location + ".generation.pending";
            await File.WriteAllTextAsync(sibling, "other store", CancellationToken.None);
            await File.WriteAllTextAsync(sibling + ".lock", string.Empty, CancellationToken.None);
            using var reopened = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), location, options with { Reopen = true }, null);
            _ = await Assert.That(File.Exists(sibling)).IsTrue();
            _ = reopened.Compact(0);
            _ = NodeExceptionAssert.For<IOException>().Throws(reopened, static store => store.CheckpointHeads());

            _ = await Assert.That(await File.ReadAllTextAsync(sibling, CancellationToken.None)).IsEqualTo("other store");
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Unreclaimed files stop the next durable compaction before it publishes.</summary>
    [Test]
    public async Task DeferredCompactionReportsNoPublication()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using var store = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), path, new DiskStore.Options(64, 0, false, false, 0, 0, 317), null);
            store.Set(7, "key"u8, "value"u8, 0);
            store.CheckpointHeads();
            _ = store.Compact(0);
            File.Delete(path + ".commit");
            _ = Directory.CreateDirectory(path + ".commit");
            store.CheckpointHeads();

            var result = store.Compact(0);
            _ = await Assert.That(result.Published).IsFalse();
            _ = await Assert.That(store.GetUnderResidentStripe(7, "key"u8, [], 0, out _)).IsEqualTo(5);
        }
        finally
        {
            folder.Delete(true);
        }
    }
}
