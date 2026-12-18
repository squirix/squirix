using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// Input validation of a local-owner update, the pinned deadline it journals, and the liveness rules of the raw decision read that
/// touch, expiration removal and update share.
/// </summary>
/// <remarks>Recovery reads the wall clock, so the write clock starts two hours in the past and the deadlines are measured in hours.</remarks>
[Immutable]
public sealed class JournalDecidedEntryUpdateTests : IsolatedStorageTestBase
{
    private const string CacheName = JournalReplayKit.CacheName;
    private const string Key = JournalReplayKit.Key;

    private static readonly TimeSpan PastStart = TimeSpan.FromHours(-2);
    private static readonly TimeSpan Ttl = TimeSpan.FromHours(3);

    private readonly Meter _testMeter = new("test");

    /// <inheritdoc />
    protected override string TempDirectoryName => "squirix-journal-decided-update";

    /// <summary>A touch of an entry that expires exactly now skips without a frame and drops the dead node from memory.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ExpiredAtNowIsSkippedAndDropped(CancellationToken cancellationToken)
    {
        var kit = new JournalReplayKit(Dir);
        var clock = JournalReplayKit.CreateWriteClock(PastStart);
        await using var session = await kit.OpenAsync(clock, cancellationToken);
        ILocalCacheStats stats = session.Physical;
        session.Physical.Set(new CacheKey(CacheName, Key), new NodeCacheEntry<string>("v", expiresUtc: clock.GetUtcNow().UtcDateTime), cancellationToken);
        _ = await Assert.That(stats.EntryCount).IsEqualTo(1);

        _ = await Assert.That(await session.Cache.TouchAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), Ttl, cancellationToken)).IsFalse();

        _ = await Assert.That(stats.EntryCount).IsEqualTo(0);
        _ = await Assert.That(kit.CountJournalRecords(cancellationToken)).IsEqualTo(0);
    }

    /// <summary>An entry that expires one tick after now is still live for the decision, so a touch applies.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LiveByOneTickIsTouched(CancellationToken cancellationToken)
    {
        var kit = new JournalReplayKit(Dir);
        var clock = JournalReplayKit.CreateWriteClock(PastStart);
        await using var session = await kit.OpenAsync(clock, cancellationToken);
        session.Physical.Set(new CacheKey(CacheName, Key), new NodeCacheEntry<string>("v", expiresUtc: clock.GetUtcNow().UtcDateTime.AddTicks(1)), cancellationToken);

        _ = await Assert.That(await session.Cache.TouchAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), Ttl, cancellationToken)).IsTrue();
    }

    /// <summary>A large update of a missing key still appends nothing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MissingKeyLargeUpdateAppendsNothing(CancellationToken cancellationToken)
    {
        var kit = new JournalReplayKit(Dir);
        await using var session = await kit.OpenAsync(JournalReplayKit.CreateWriteClock(PastStart), cancellationToken);
        var value = new string('x', EntryLimitKit.LargeFixtureBytes);

        _ = await Assert.That(await session.Cache.UpdateAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), value, cancellationToken)).IsFalse();

        _ = await Assert.That(kit.CountJournalRecords(cancellationToken)).IsEqualTo(0);
    }

    /// <summary>A large update is journaled with its existing tags.</summary>
    /// <param name="groupCommit">Whether group commit is on.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LargeUpdatePreservesTags(bool groupCommit, CancellationToken cancellationToken)
    {
        var kit = new JournalReplayKit(Dir, groupCommit, journalMaxSegmentMb: 5);
        await using var session = await kit.OpenAsync(JournalReplayKit.CreateWriteClock(PastStart), cancellationToken);
        var tags = new Dictionary<string, string>(StringComparer.Ordinal) { ["team"] = "a" }.ToFrozenDictionary(StringComparer.Ordinal);
        await session.Cache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), new NodeCacheEntry<string>("v", tags: tags), cancellationToken);
        var framesBefore = kit.CountJournalRecords(cancellationToken);

        var largeValue = new string('x', EntryLimitKit.LargeFixtureBytes);
        _ = await Assert.That(await session.Cache.UpdateAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), largeValue, cancellationToken)).IsTrue();
        _ = await Assert.That(kit.CountJournalRecords(cancellationToken)).IsEqualTo(framesBefore + 1);
        _ = await Assert.That(session.Physical.GetEntry(new CacheKey(CacheName, Key), cancellationToken)!.Tags!["team"]).IsEqualTo("a");
        await session.Cache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), new NodeCacheEntry<string>("w"), cancellationToken);
        _ = await Assert.That(session.Physical.GetEntry(new CacheKey(CacheName, Key), cancellationToken)!.Value).IsEqualTo("w");
    }

    /// <summary>An update pins an off-millisecond deadline the entry already holds, so memory, journal and replay agree on the rounded-up instant.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdatePinsHeldDeadlineEverywhere(CancellationToken cancellationToken)
    {
        var kit = new JournalReplayKit(Dir);
        var clock = JournalReplayKit.CreateWriteClock(PastStart, 1);
        var start = clock.GetUtcNow().UtcDateTime;
        NodeCacheEntry<string>? memory;
        await using (var session = await kit.OpenAsync(clock, cancellationToken))
        {
            session.Physical.Set(new CacheKey(CacheName, Key), new NodeCacheEntry<string>("v", expiresUtc: start.Add(Ttl)), cancellationToken);
            _ = await Assert.That(await session.Cache.UpdateAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), "w", cancellationToken)).IsTrue();
            memory = session.Physical.GetEntry(new CacheKey(CacheName, Key), cancellationToken);
        }

        var expected = start.AddTicks(-1).Add(Ttl).AddMilliseconds(1);
        var journaled = kit.ReadLastJournaledPut(cancellationToken);
        var recovered = await kit.RecoverAsync(JournalReplayKit.CreateRestartClock(), cancellationToken);
        var replayed = recovered.GetEntry(new CacheKey(CacheName, Key), cancellationToken);

        _ = await Assert.That(memory!.ExpiresUtc).IsEqualTo(expected);
        _ = await Assert.That(journaled.ExpiresUtc).IsEqualTo(expected);
        _ = await Assert.That(replayed!.ExpiresUtc).IsEqualTo(expected);
    }

    /// <inheritdoc />
    protected override void DisposeManaged()
    {
        _testMeter.Dispose();
        base.DisposeManaged();
    }
}
