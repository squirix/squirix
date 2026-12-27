using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text.Unicode;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Core;

/// <summary>Central validation for user cache entry keys.</summary>
internal static class CacheKeyValidator
{
    /// <summary>Maximum allowed length for a cache key in UTF-16 code units.</summary>
    internal const int MaxLength = RangePartitioner.MaxKeyLength;

    /// <summary>Maps U+0000 through U+001F and U+0080 through U+009F to zero. DEL is checked separately.</summary>
    private const ushort ControlRangeMask = 0xFF60;

    private const ushort DeleteControl = 0x007F;
    private const ushort FirstPrintable = ' ';
    private const ushort PrintableWidth = '~' - FirstPrintable;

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

    [SkipLocalsInit]
    internal static bool TryPrepareUtf8(string cacheName, ReadOnlyMemory<byte> key, out Utf8CacheKey lookup)
    {
        lookup = default;
        if (key.IsEmpty || key.Length > MaxLength * 3)
            return false;

        Span<char> chars = stackalloc char[Math.Min(key.Length, MaxLength)];
        if (Utf8.ToUtf16(key.Span, chars, out _, out var written, false) != OperationStatus.Done)
            return false;

        ReadOnlySpan<char> decoded = chars[..written];
        if (IsWhiteSpaceOnly(decoded) || ContainsControl(decoded))
            return false;

        lookup = new Utf8CacheKey(key, CacheKey.LookupHash(cacheName, decoded));
        return true;
    }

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

        // Printable ASCII excludes both control characters and UTF-16 surrogates.
        if (IsPrintableAscii(key))
        {
            error = default;
            return true;
        }

        if (ContainsControl(key))
        {
            error = ServerKeyValidationError.ControlCharacters;
            return false;
        }

        if (!Utf16Validator.IsWellFormed(key))
        {
            error = ServerKeyValidationError.InvalidEncoding;
            return false;
        }

        error = default;
        return true;
    }

    internal static bool TryValidate(string? key, IRoutedKeyContext? routing, out ServerKeyValidationError error)
    {
        if (routing?.TryGet(key, out var routedError) != true)
            return TryValidate(key, out error);

        error = routedError.GetValueOrDefault();
        return routedError == null;
    }

    /// <summary>Validates a key and returns it, or throws <see cref="ArgumentException" />.</summary>
    /// <param name="key">The key to validate.</param>
    /// <param name="parameterName">The caller parameter name for the exception.</param>
    /// <param name="routing">The inbound routing result, if available for this key.</param>
    /// <returns>The original key when valid.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="key" /> is invalid.</exception>
    internal static string Validate(string? key, string parameterName, IRoutedKeyContext? routing = null) =>
        TryValidate(key, routing, out var error) ? key! : throw new ArgumentException(GetMessage(error), parameterName);

    /// <summary>Checks the key for C0 and C1 control characters.</summary>
    /// <param name="key">The key to inspect.</param>
    /// <returns><see langword="true" /> when the key contains a control character.</returns>
    private static bool ContainsControl(ReadOnlySpan<char> key)
    {
        if (Vector256.IsHardwareAccelerated && key.Length >= Vector256<ushort>.Count)
            return ContainsControl256(MemoryMarshal.Cast<char, ushort>(key));

        if (Vector128.IsHardwareAccelerated && key.Length >= Vector128<ushort>.Count)
            return ContainsControl128(MemoryMarshal.Cast<char, ushort>(key));

        for (var i = 0; i < key.Length; i++)
        {
            if (char.IsControl(key[i]))
                return true;
        }

        return false;
    }

    private static bool ContainsControl128(ReadOnlySpan<ushort> key)
    {
        var width = Vector128<ushort>.Count;
        var last = key.Length - width;
        var mask = Vector128.Create(ControlRangeMask);
        var delete = Vector128.Create(DeleteControl);
        for (var offset = 0; offset < last; offset += width)
        {
            if (MatchesControl(Vector128.Create(key[offset..]), mask, delete))
                return true;
        }

        return MatchesControl(Vector128.Create(key[last..]), mask, delete);
    }

    private static bool ContainsControl256(ReadOnlySpan<ushort> key)
    {
        var width = Vector256<ushort>.Count;
        var last = key.Length - width;
        var mask = Vector256.Create(ControlRangeMask);
        var delete = Vector256.Create(DeleteControl);
        for (var offset = 0; offset < last; offset += width)
        {
            if (MatchesControl(Vector256.Create(key[offset..]), mask, delete))
                return true;
        }

        return MatchesControl(Vector256.Create(key[last..]), mask, delete);
    }

    private static bool IsPrintableAscii(ReadOnlySpan<char> key)
    {
        // Unsigned subtraction puts both control characters and non-ASCII units above the printable range.
        var units = MemoryMarshal.Cast<char, ushort>(key);
        if (Vector256.IsHardwareAccelerated && units.Length >= Vector256<ushort>.Count)
        {
            var start = Vector256.Create(FirstPrintable);
            var limit = Vector256.Create(PrintableWidth);
            var last = units.Length - Vector256<ushort>.Count;
            for (var offset = 0; offset < last; offset += Vector256<ushort>.Count)
            {
                if (Vector256.GreaterThanAny(Vector256.Create(units[offset..]) - start, limit))
                    return false;
            }

            return !Vector256.GreaterThanAny(Vector256.Create(units[last..]) - start, limit);
        }

        if (Vector128.IsHardwareAccelerated && units.Length >= Vector128<ushort>.Count)
            return IsPrintableAscii128(units);

        foreach (var unit in units)
        {
            if (unit is < ' ' or > '~')
                return false;
        }

        return true;
    }

    private static bool IsPrintableAscii128(ReadOnlySpan<ushort> units)
    {
        var start = Vector128.Create(FirstPrintable);
        var limit = Vector128.Create(PrintableWidth);
        var last = units.Length - Vector128<ushort>.Count;
        for (var offset = 0; offset < last; offset += Vector128<ushort>.Count)
        {
            if (Vector128.GreaterThanAny(Vector128.Create(units[offset..]) - start, limit))
                return false;
        }

        return !Vector128.GreaterThanAny(Vector128.Create(units[last..]) - start, limit);
    }

    private static bool IsWhiteSpaceOnly(ReadOnlySpan<char> key)
    {
        for (var i = 0; i < key.Length; i++)
        {
            if (!char.IsWhiteSpace(key[i]))
                return false;
        }

        return true;
    }

    private static bool MatchesControl(Vector256<ushort> key, Vector256<ushort> mask, Vector256<ushort> delete)
    {
        var ranges = Vector256.Equals(key & mask, Vector256<ushort>.Zero);
        return (ranges | Vector256.Equals(key, delete)) != Vector256<ushort>.Zero;
    }

    private static bool MatchesControl(Vector128<ushort> key, Vector128<ushort> mask, Vector128<ushort> delete)
    {
        var ranges = Vector128.Equals(key & mask, Vector128<ushort>.Zero);
        return (ranges | Vector128.Equals(key, delete)) != Vector128<ushort>.Zero;
    }
}
