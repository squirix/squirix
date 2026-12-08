using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Codecs;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests;

/// <summary>Verifies that <see cref="CacheEntryCodec" /> Try paths return <see langword="false" /> for input they cannot map instead of throwing.</summary>
[Immutable]
public sealed class CacheEntryCodecRejectionTests : ServerUnitTestBase
{
    private const long AboveIntRange = int.MaxValue + 1L;
    private const long BelowIntRange = int.MinValue - 1L;
    private const long IntMaxAsLong = int.MaxValue;
    private const long IntMinAsLong = int.MinValue;

    /// <summary>An integer outside the int range does not map into an int cache, and the long range still maps into a long cache.</summary>
    [Test]
    public async Task OutOfRangeIntegerDoesNotMapToInt()
    {
        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut(AboveIntRange), out _, out _)).IsFalse();
        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut(BelowIntRange), out _, out _)).IsFalse();
        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut(long.MaxValue), out _, out _)).IsFalse();
        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut(IntMaxAsLong), out var max, out _)).IsTrue();
        _ = await Assert.That(max is { Value: int.MaxValue }).IsTrue();
        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut(IntMinAsLong), out var min, out _)).IsTrue();
        _ = await Assert.That(min is { Value: int.MinValue }).IsTrue();
        _ = await Assert.That(CacheEntryCodec.TryRead<long>(JournalEntryPayloadKit.EncodePut(long.MaxValue), out _, out _)).IsTrue();
    }
}
