using System;
using System.Globalization;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Unit tests for <see cref="JournalEntryExpirationMaterializer" />.</summary>
[Immutable]
public sealed class JournalEntryExpirationMaterializerTests
{
    private static readonly DateTime Boundary = new(2026, 1, 1, 0, 0, 0, 5, DateTimeKind.Utc);

    /// <summary>A durable write pins a relative deadline and an absolute-only deadline alike.</summary>
    [Test]
    public async Task DurableWritePinsEffectiveDeadline()
    {
        var now = Boundary.AddTicks(3);
        var relative = JournalEntryExpirationMaterializer.ForDurableWrite(new NodeCacheEntry<string>("v", expiration: TimeSpan.FromSeconds(1)), now);
        var absolute = JournalEntryExpirationMaterializer.ForDurableWrite(new NodeCacheEntry<string>("v", expiresUtc: now.AddSeconds(1)), now);

        _ = await Assert.That(relative.ExpiresUtc).IsEqualTo(now.AddSeconds(1));
        _ = await Assert.That(absolute.ExpiresUtc).IsEqualTo(now.AddSeconds(1));
        _ = await Assert.That(relative.Expiration).IsNull();
    }

    /// <summary>ForDurableWrite resolves a relative TTL against the given instant and keeps the earliest deadline.</summary>
    [Test]
    public async Task DurableWriteUsesEarliestDeadline()
    {
        var write = DateTime.Parse("2020-01-01T00:00:00Z", CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

        var relativeWins = new NodeCacheEntry<string> { Value = "v", Expiration = TimeSpan.FromSeconds(30), ExpiresUtc = write.AddMinutes(5) };
        var resolvedRelative = JournalEntryExpirationMaterializer.ForDurableWrite(relativeWins, write);

        _ = await Assert.That(resolvedRelative.Expiration).IsNull();
        _ = await Assert.That(resolvedRelative.ExpiresUtc).IsEqualTo(write.AddSeconds(30));

        var absoluteWins = new NodeCacheEntry<string> { Value = "v", Expiration = TimeSpan.FromMinutes(5), ExpiresUtc = write.AddSeconds(10) };
        var resolvedAbsolute = JournalEntryExpirationMaterializer.ForDurableWrite(absoluteWins, write);

        _ = await Assert.That(resolvedAbsolute.Expiration).IsNull();
        _ = await Assert.That(resolvedAbsolute.ExpiresUtc).IsEqualTo(write.AddSeconds(10));

        var absoluteOnly = new NodeCacheEntry<string> { Value = "v", ExpiresUtc = write.AddSeconds(10) };
        _ = await Assert.That(JournalEntryExpirationMaterializer.ForDurableWrite(absoluteOnly, write)).IsSameReferenceAs(absoluteOnly);
    }

    /// <summary>A journal frame takes an absolute deadline as is.</summary>
    [Test]
    public async Task JournalWriteKeepsAbsoluteDeadline()
    {
        _ = await Assert.That(JournalEntryExpirationMaterializer.ForJournalWrite(Boundary, null)).IsEqualTo(Boundary);
        _ = await Assert.That(JournalEntryExpirationMaterializer.ForJournalWrite(null, null)).IsNull();
    }

    /// <summary>A relative expiration reaching the journal write is refused: it must be resolved on the server clock first.</summary>
    [Test]
    public async Task JournalWriteRejectsRelativeExpiration()
    {
        var thrown = NodeExceptionAssert.For<InvalidOperationException>().Throws(
            TimeSpan.FromSeconds(1),
            static relative => _ = JournalEntryExpirationMaterializer.ForJournalWrite(null, relative));

        _ = await Assert.That(thrown.Message).Contains("server clock", StringComparison.Ordinal);
    }

    /// <summary>Every representable nonzero tick is preserved, including both sides of a millisecond boundary.</summary>
    /// <param name="delta">The offset from a whole millisecond in ticks.</param>
    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(1)]
    public async Task DeadlineKeepsExactTicks(int delta)
    {
        var deadline = Boundary.AddTicks(delta);
        _ = await Assert.That(JournalEntryExpirationMaterializer.NormalizeDeadline(deadline)).IsEqualTo(deadline);
    }

    /// <summary>A relative TTL saturates without wrapping or losing the last tick.</summary>
    [Test]
    public async Task DeadlineBoundsAndNone()
    {
        var entry = new NodeCacheEntry<string>("v", expiration: TimeSpan.FromTicks(2));
        var stored = JournalEntryExpirationMaterializer.ForDurableWrite(entry, DateTime.MaxValue.AddTicks(-1));
        _ = await Assert.That(stored.ExpiresUtc).IsEqualTo(DateTime.MaxValue);
        _ = await Assert.That(JournalEntryExpirationMaterializer.NormalizeDeadline(null)).IsNull();
        _ = await Assert.That(JournalEntryExpirationMaterializer.NormalizeDeadline(DateTime.MinValue)).IsEqualTo(new DateTime(1, DateTimeKind.Utc));
    }

    /// <summary>An entry with only a relative expiration measures the same encoded length as its frame once the deadline is resolved.</summary>
    [Test]
    public async Task SizingMatchesResolvedFrame()
    {
        var entry = new NodeCacheEntry<string> { Value = "v", Expiration = TimeSpan.FromSeconds(30) };

        var measured = PreparedJournalEntryBase.MeasureEncodedLength(entry);
        var written = JournalEntryPayload.PrepareEncode(JournalEntryExpirationMaterializer.ForDurableWrite(entry, Boundary)).EncodedLength;

        _ = await Assert.That(measured).IsEqualTo(written);
    }
}
