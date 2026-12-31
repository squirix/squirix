using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>Integration coverage for on-disk journal quota hard-limit rejection.</summary>
public sealed class JournalDiskQuotaTests : NodeIntegrationTestBase
{
    /// <summary>Size of each filling append: the smallest cap fills in a few appends, and a rejected one leaves less room than another.</summary>
    private const int FillBytes = 2 * 1024 * 1024;

    /// <summary>
    /// Fills the smallest accepted journal cap until durable appends are rejected without crashing the node,
    /// and verifies readiness plus <c language="csharp">journalDisk</c> pressure details remain available.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WriteAtCapFailsReadyStaysHealthy(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(
            "node_journal_quota",
            "node_journal_replica",
            new IntegrationStartOptions
            {
                ReplicaCount = 2,
                PersistenceOptions = new PersistenceOptions
                {
                    // The smallest cap the options accept: one segment that still holds the largest frame.
                    JournalMaxTotalBytesMb = JournalSegmentLimits.MinimumSegmentMb(EntryLimits.MaxReplicatedValueBytes),
                    JournalMaxSegmentMb = JournalSegmentLimits.MinimumSegmentMb(EntryLimits.MaxReplicatedValueBytes),
                },
            },
            cancellationToken);
        var node = cluster["node_journal_quota"];
        var uri = node.ManagementUri;

        var journal = node.GetRequiredService<IJournalCoordinator>();
        _ = await Assert.That(journal.MaxBytes).IsEqualTo(JournalSegmentLimits.MinimumSegmentMb(EntryLimits.MaxReplicatedValueBytes) * 1024L * 1024L);

        // The high-water snapshot decodes these frames before the quota is exhausted.
        var payload = JournalEntryPayloadKit.EncodePut(new byte[FillBytes]);
        var rejection = await FillUntilJournalQuotaAsync(journal, payload, cancellationToken);
        _ = await Assert.That(rejection is JournalCapacityExceededException).IsTrue();

        using (var live = await HttpClient.GetAsync(new Uri(uri, "/health/ready"), cancellationToken))
            _ = live.EnsureSuccessStatusCode();

        await AssertJournalDiskPressureAsync(uri, cancellationToken);

        // Node remains usable for another capacity-miss after the first rejection (pipeline not failed).
        var cacheKey = new CacheKey(ServerCacheNames.DefaultNamespace, "quota:again");
        var second = await NodeAsyncAssert.ThrowsAsync<JournalCapacityExceededException>(
            journal.AppendPutAsync(cacheKey, payload, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(second).IsNotNull();
    }

    private static async Task<Exception> FillUntilJournalQuotaAsync(IJournalCoordinator journal, byte[] payload, CancellationToken cancellationToken)
    {
        for (var i = 0; i < 32; i++)
        {
            try
            {
                await journal.AppendPutAsync(new CacheKey(ServerCacheNames.DefaultNamespace, $"quota:k{i}"), payload, cancellationToken).ConfigureAwait(false);
            }
            catch (JournalCapacityExceededException ex)
            {
                return ex;
            }
            catch (InvalidOperationException ex) when (ex.InnerException is JournalCapacityExceededException capacity)
            {
                return capacity;
            }
        }

        Assert.Fail($"Expected journal capacity rejection. used={journal.UsedBytes} max={journal.MaxBytes} high={journal.HighWaterBytes}");
        throw new InvalidOperationException("unreachable");
    }

    private async Task AssertJournalDiskPressureAsync(Uri uri, CancellationToken cancellationToken)
    {
        var text = await HttpClient.GetStringAsync(new Uri(uri, "/health/ready/details"), cancellationToken).ConfigureAwait(false);
        using var document = JsonDocument.Parse(text);
        var details = document.RootElement.Clone();
        _ = await Assert.That(details.TryGetProperty("journalDisk", out var journalDisk)).IsTrue();
        var state = journalDisk.GetProperty("state").GetString();
        _ = await Assert.That(string.Equals(state, "high", StringComparison.Ordinal) || string.Equals(state, "critical", StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(journalDisk.GetProperty("usedBytes").GetInt64() >= journalDisk.GetProperty("highWaterBytes").GetInt64()).IsTrue();
    }
}
