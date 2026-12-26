using System;
using System.IO;
using System.Security.Cryptography;

namespace Squirix.Server.Networking.Management;

/// <summary>A startup-loaded credential restricted to management diagnostics.</summary>
internal sealed class MonitoringApiKey
{
    private readonly byte[] _value;

    private MonitoringApiKey(byte[] value)
    {
        _value = value;
    }

    internal static MonitoringApiKey? Load(string? path)
    {
        if (path == null)
            return null;
        try
        {
            using var handle = File.OpenHandle(path);
            Span<byte> bytes = stackalloc byte[67];
            var length = 0;
            while (length < bytes.Length)
            {
                var read = RandomAccess.Read(handle, bytes[length..], length);
                if (read == 0)
                    break;
                length += read;
            }

            if (length == 66 && bytes[64] == 13 && bytes[65] == 10)
                length = 64;
            else if (length == 65 && bytes[64] == 10)
                length = 64;
            if (length != 64)
                throw new InvalidOperationException();
            Span<char> characters = stackalloc char[64];
            for (var i = 0; i < characters.Length; i++)
                characters[i] = Convert.ToChar(bytes[i]);
            var value = Decode(characters);
            CryptographicOperations.ZeroMemory(bytes);
            characters.Clear();
            return value == null ? throw new InvalidOperationException() : new MonitoringApiKey(value);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or InvalidOperationException or NotSupportedException)
        {
            // File exceptions may include the configured secret path; do not retain them.
#pragma warning disable MA0054
            throw new InvalidOperationException(
                "SQUIRIX_MONITORING_API_KEY_FILE must reference a readable file containing exactly 64 hexadecimal characters with an optional terminal newline.");
#pragma warning restore MA0054
        }
    }

    internal bool Matches(string credential)
    {
        var candidate = Decode(credential);
        if (candidate == null)
            return false;
        var matches = CryptographicOperations.FixedTimeEquals(_value, candidate);
        CryptographicOperations.ZeroMemory(candidate);
        return matches;
    }

    private static byte[]? Decode(ReadOnlySpan<char> value)
    {
        if (value.Length != 64)
            return null;
        foreach (var character in value)
        {
            if (!char.IsAsciiHexDigit(character))
                return null;
        }

        return Convert.FromHexString(value);
    }
}
