using System;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Core;

/// <summary>Covers cache key validation and display formatting.</summary>
[Immutable]
public sealed class CacheKeyValidatorTests : ServerUnitTestBase
{
    /// <summary>CacheKey formats default and namespaced keys.</summary>
    [Test]
    public async Task CacheKeyToStringFormatsNamespaceAndKey()
    {
        _ = await Assert.That(new CacheKey(string.Empty, "plain").ToString()).IsEqualTo("plain");
        _ = await Assert.That(new CacheKey("ns", "plain").ToString()).IsEqualTo("ns:plain");
        _ = await Assert.That(CacheKey.Default("k").ToString()).IsEqualTo(ServerCacheNames.DefaultNamespace + ":k");
    }

    /// <summary>GetMessage rejects unknown enum values.</summary>
    [Test]
    public void GetMessageRejectsUnknownError()
    {
        var raw = 42;
        var error = Unsafe.As<int, ServerKeyValidationError>(ref raw);
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(error, static value => _ = CacheKeyValidator.GetMessage(value));
    }

    /// <summary>Validate throws ArgumentException with the caller parameter name.</summary>
    [Test]
    public async Task ThrowsArgumentForInvalidCacheKeys()
    {
        var ex = NodeExceptionAssert.For<ArgumentException>().Throws(default(string?), static key => _ = CacheKeyValidator.Validate(key, "entryKey"));
        _ = await Assert.That(ex.ParamName).IsEqualTo("entryKey");
        _ = await Assert.That(CacheKeyValidator.GetMessage(ServerKeyValidationError.Required)).IsEqualTo("Cache key is required.");
        _ = await Assert.That(ex.Message).Contains("Cache key is required.", StringComparison.Ordinal);
    }

    /// <summary>Accepts ordinary keys and returns stable required/control/too-long diagnostics.</summary>
    [Test]
    public async Task ValidateCoversSuccessAndFailurePaths()
    {
        _ = await Assert.That(CacheKeyValidator.TryValidate("ok", out var ok)).IsTrue();
        _ = await Assert.That(ok).IsEqualTo(default);
        _ = await Assert.That(CacheKeyValidator.Validate("ok", "key")).IsEqualTo("ok");

        _ = await Assert.That(CacheKeyValidator.TryValidate(null, out var required)).IsFalse();
        _ = await Assert.That(required).IsEqualTo(ServerKeyValidationError.Required);
        _ = await Assert.That(CacheKeyValidator.GetMessage(required)).IsEqualTo("Cache key is required.");

        _ = await Assert.That(CacheKeyValidator.TryValidate("   ", out var whitespace)).IsFalse();
        _ = await Assert.That(whitespace).IsEqualTo(ServerKeyValidationError.Required);

        _ = await Assert.That(CacheKeyValidator.TryValidate("a\tb", out var control)).IsFalse();
        _ = await Assert.That(control).IsEqualTo(ServerKeyValidationError.ControlCharacters);
        _ = await Assert.That(CacheKeyValidator.GetMessage(control)).IsEqualTo("Cache key contains control characters.");

        var tooLong = new string('k', 1025);
        _ = await Assert.That(CacheKeyValidator.TryValidate(tooLong, out var length)).IsFalse();
        _ = await Assert.That(length).IsEqualTo(ServerKeyValidationError.TooLong);
        _ = await Assert.That(CacheKeyValidator.GetMessage(length)).IsEqualTo("Cache key exceeds the maximum length of 1024 characters.");

        var max = new string('k', 1024);
        _ = await Assert.That(CacheKeyValidator.TryValidate(max, out _)).IsTrue();
    }

    /// <summary>Rejects a C0 or C1 control character at the start, middle and end of a key.</summary>
    /// <param name="code">The UTF-16 code unit of the control character.</param>
    [Test]
    [Arguments(0)]
    [Arguments(0x1F)]
    [Arguments(0x7F)]
    [Arguments(0x80)]
    [Arguments(0x9F)]
    public async Task RejectsControlCharactersAtAnyPosition(int code)
    {
        var control = char.ConvertFromUtf32(code);

        foreach (var key in new[] { control + "abc", "ab" + control + "cd", "abc" + control, new string('k', 600) + control + new string('k', 100) })
        {
            _ = await Assert.That(CacheKeyValidator.TryValidate(key, out var error)).IsFalse();
            _ = await Assert.That(error).IsEqualTo(ServerKeyValidationError.ControlCharacters);
            _ = await Assert.That(CacheKeyValidator.TryPrepareUtf8("orders", Encoding.UTF8.GetBytes(key), out _)).IsFalse();
        }
    }

    /// <summary>Accepts characters next to the control ranges and other non-control Unicode.</summary>
    /// <param name="code">The UTF-16 code unit of the character.</param>
    [Test]
    [Arguments(0x20)]
    [Arguments(0x7E)]
    [Arguments(0xA0)]
    [Arguments(0xAD)]
    [Arguments(0x2028)]
    [Arguments(0x4E2D)]
    [Arguments(0x1F600)]
    public async Task AcceptsNonControlCharacters(int code)
    {
        var key = "a" + char.ConvertFromUtf32(code) + "b";

        _ = await Assert.That(CacheKeyValidator.TryValidate(key, out _)).IsTrue();
    }

    /// <summary>Prepares a valid UTF-8 key and hashes only the decoded characters.</summary>
    /// <param name="length">The number of multibyte UTF-8 characters.</param>
    [Test]
    [Arguments(16)]
    [Arguments(1024)]
    public async Task PreparesMultibyteKeyWithinCharacterLimit(int length)
    {
        const string cacheName = "orders";
        var key = new string('中', length);
        ReadOnlyMemory<byte> utf8 = Encoding.UTF8.GetBytes(key);

        _ = await Assert.That(CacheKeyValidator.TryPrepareUtf8(cacheName, utf8, out var lookup)).IsTrue();
        _ = await Assert.That(lookup.Hash).IsEqualTo(new CacheKey(cacheName, key).GetHashCode());
        _ = await Assert.That(lookup.Bytes.Equals(utf8)).IsTrue();
    }

    /// <summary>A key within the byte limit can still exceed the decoded character limit.</summary>
    [Test]
    public async Task RejectsUtf8KeyBeyondCharacterLimit()
    {
        var key = Encoding.UTF8.GetBytes(new string('k', 1025));
        _ = await Assert.That(CacheKeyValidator.TryPrepareUtf8("orders", key, out _)).IsFalse();
    }

    /// <summary>Malformed UTF-8 cannot alias a valid replacement character during direct lookup.</summary>
    [Test]
    public async Task RejectsMalformedUtf8WithoutReplacingBytes()
    {
        foreach (byte[] invalid in new byte[][] { [0xC0, 0x80], [0xED, 0xA0, 0x80], [0xF4, 0x90, 0x80, 0x80], [0xFF] })
            _ = await Assert.That(CacheKeyValidator.TryPrepareUtf8("orders", invalid, out _)).IsFalse();

        _ = await Assert.That(CacheKeyValidator.TryPrepareUtf8("orders", Encoding.UTF8.GetBytes("\uFFFD"), out _)).IsTrue();
    }

    /// <summary>Rejects an incomplete multibyte character after decoding a valid prefix.</summary>
    [Test]
    public async Task RejectsTruncatedUtf8AfterValidPrefix()
    {
        ReadOnlyMemory<byte> key = new byte[] { 0x61, 0xE4, 0xB8 };
        _ = await Assert.That(CacheKeyValidator.TryPrepareUtf8("orders", key, out _)).IsFalse();
    }

    /// <summary>Verifies the last code unit is covered on both sides of each vector width.</summary>
    /// <param name="length">The key length in UTF-16 code units.</param>
    [Test]
    [Arguments(7)]
    [Arguments(8)]
    [Arguments(9)]
    [Arguments(15)]
    [Arguments(16)]
    [Arguments(17)]
    [Arguments(32)]
    [Arguments(33)]
    public async Task RejectsControlAtVectorTail(int length)
    {
        var prefix = new string('k', length - 1);
        _ = await Assert.That(CacheKeyValidator.TryValidate(prefix + '\u00A0', out _)).IsTrue();
        _ = await Assert.That(CacheKeyValidator.TryValidate(prefix + '\u009F', out var error)).IsFalse();
        _ = await Assert.That(error).IsEqualTo(ServerKeyValidationError.ControlCharacters);
    }

    /// <summary>Every isolated UTF-16 code unit is valid in a key unless it is a control character or an unpaired surrogate.</summary>
    /// <param name="length">A short key or one spanning vector blocks with an overlapping tail.</param>
    [Test]
    [Arguments(3)]
    [Arguments(14)]
    [Arguments(37)]
    public async Task IsolatedUtf16CodeUnitsMatchKeyContract(int length)
    {
        var mismatches = 0;
        var key = new string('k', length).ToCharArray();
        var ch = char.MinValue;
        do
        {
            key[^1] = ch;
            var accepted = CacheKeyValidator.TryValidate(new string(key), out _);
            if (accepted == (char.IsControl(ch) || char.IsSurrogate(ch)))
                mismatches++;
        }
        while (ch++ != char.MaxValue);

        _ = await Assert.That(mismatches).IsEqualTo(0);
    }
}
