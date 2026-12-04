using System;
using System.Buffers;
using System.Text.Unicode;
using Squirix.Transport.Wire;

namespace Squirix.Server.Core;

/// <summary>Central validation for user cache entry keys.</summary>
internal static class CacheKeyValidator
{
    /// <summary>Maximum allowed length for a cache key in UTF-16 code units.</summary>
    internal const int MaxLength = RedisHashSlot.MaxKeyLength;

    private const char C0First = '\u0000';
    private const char C0Last = '\u001F';
    private const char C1First = '\u007F';
    private const char C1Last = '\u009F';

    private const string TooLongMessage = "Cache key exceeds the maximum length of 1024 characters.";

    /// <summary>Returns a stable, non-user-input diagnostic message for the given validation error.</summary>
    /// <param name="error">The validation failure.</param>
    /// <returns>English message suitable for APIs and logs (no raw key material).</returns>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="error" /> is not a known validation failure.</exception>
    internal static string GetMessage(ServerKeyValidationError error) => error switch
    {
        ServerKeyValidationError.Required => "Cache key is required.",
        ServerKeyValidationError.TooLong => TooLongMessage,
        ServerKeyValidationError.ControlCharacters => "Cache key contains control characters.",
        ServerKeyValidationError.InvalidEncoding => "Cache key contains invalid UTF-16.",
        _ => throw new ArgumentOutOfRangeException(nameof(error), "Unsupported cache key validation error."),
    };

    /// <summary>Attempts to validate a key without throwing.</summary>
    /// <param name="key">The key to validate.</param>
    /// <param name="error">The failure reason when validation fails.</param>
    /// <returns><see langword="true" /> if the key is valid; otherwise <see langword="false" />.</returns>
    internal static bool TryValidate(string? key, out ServerKeyValidationError error)
    {
        if (string.IsNullOrEmpty(key) || IsWhiteSpaceOnly(key))
        {
            error = ServerKeyValidationError.Required;
            return false;
        }

        if (key.Length > MaxLength)
        {
            error = ServerKeyValidationError.TooLong;
            return false;
        }

        if (ContainsControl(key))
        {
            error = ServerKeyValidationError.ControlCharacters;
            return false;
        }

        if (!RedisHashSlot.IsWellFormedUtf16(key))
        {
            error = ServerKeyValidationError.InvalidEncoding;
            return false;
        }

        error = default;
        return true;
    }

    internal static bool TryPrepareUtf8(string cacheName, ReadOnlyMemory<byte> key, out Utf8CacheKey lookup)
    {
        lookup = default;
        if (key.IsEmpty || key.Length > MaxLength * 3)
            return false;

        Span<char> chars = stackalloc char[Math.Min(key.Length, MaxLength)];
        if (Utf8.ToUtf16(key.Span, chars, out _, out var written, false) != OperationStatus.Done)
            return false;

        var decoded = chars[..written];
        if (IsWhiteSpaceOnly(decoded) || ContainsControl(decoded))
            return false;

        lookup = new Utf8CacheKey(key, CacheKey.LookupHash(cacheName, decoded));
        return true;
    }

    internal static bool TryValidate(string? key, IRoutedKeyContext? routing, out ServerKeyValidationError error)
    {
        if (routing?.TryGet(key, out var routedError) == true)
        {
            error = routedError.GetValueOrDefault();
            return routedError == null;
        }

        return TryValidate(key, out error);
    }

    /// <summary>Validates a key and returns it, or throws <see cref="ArgumentException" />.</summary>
    /// <param name="key">The key to validate.</param>
    /// <param name="parameterName">The caller parameter name for the exception.</param>
    /// <param name="routing">The inbound routing result, if available for this key.</param>
    /// <returns>The original key when valid.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="key" /> is invalid.</exception>
    internal static string Validate(string? key, string parameterName, IRoutedKeyContext? routing = null) =>
        TryValidate(key, routing, out var error) ? key! : throw new ArgumentException(GetMessage(error), parameterName);

    /// <summary>Equivalent to <see cref="char.IsControl(char)" /> over the string: C0 and C1 control ranges.</summary>
    /// <param name="key">The key to inspect.</param>
    /// <returns><see langword="true" /> when the key contains a control character.</returns>
    private static bool ContainsControl(ReadOnlySpan<char> key) =>
        key.IndexOfAnyInRange(C0First, C0Last) >= 0 || key.IndexOfAnyInRange(C1First, C1Last) >= 0;

    private static bool IsWhiteSpaceOnly(ReadOnlySpan<char> key)
    {
        for (var i = 0; i < key.Length; i++)
        {
            if (!char.IsWhiteSpace(key[i]))
                return false;
        }

        return true;
    }
}
