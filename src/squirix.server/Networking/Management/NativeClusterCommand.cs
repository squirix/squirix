using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Networking.Management;

internal sealed record NativeClusterCommand(string Method, string Path, string? Bearer, string Headers, ReadOnlyMemory<byte> Prefix)
{
    internal const int MaximumBytes = 16 * 1024;

    internal static bool IsCommand(string[] start) =>
        (string.Equals(start[0], "POST", StringComparison.Ordinal) || string.Equals(start[0], "PUT", StringComparison.Ordinal)) &&
        start[1].StartsWith("/cluster/", StringComparison.Ordinal) && string.Equals(start[2], "HTTP/1.1", StringComparison.Ordinal);

    internal int Validate(out int length)
    {
        length = 0;
        var contentType = false;
        foreach (var line in Headers.Split("\r\n").AsSpan(1))
        {
            var colon = line.IndexOf(':', StringComparison.Ordinal);
            var name = line.AsSpan(0, colon);
            var value = line.AsSpan(colon + 1).Trim();
            var error = Field(name, value, ref length, ref contentType);
            if (error != 0)
                return error;
        }

        if (length == 0 || Prefix.Length > length || Path.Contains('?', StringComparison.Ordinal))
            return 400;
        var status = contentType ? 0 : 415;
        return length > MaximumBytes ? 413 : status;
    }

    internal async ValueTask ReadBodyAsync(Stream stream, Memory<byte> bytes, CancellationToken token)
    {
        Prefix.CopyTo(bytes);
        await stream.ReadExactlyAsync(bytes[Prefix.Length..], token).ConfigureAwait(false);
    }

    private static int Field(ReadOnlySpan<char> name, ReadOnlySpan<char> value, ref int length, ref bool contentType)
    {
        if (name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase))
            return length == 0 && int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out length) && length > 0 ? 0 : 400;
        if (name.Equals("Transfer-Encoding", StringComparison.OrdinalIgnoreCase) || name.Equals("Expect", StringComparison.OrdinalIgnoreCase))
            return 400;
        if (name.Equals("Content-Encoding", StringComparison.OrdinalIgnoreCase))
            return 415;
        if (!name.Equals("Content-Type", StringComparison.OrdinalIgnoreCase))
            return 0;
        if (contentType)
            return 400;

        contentType = value.Equals("application/json", StringComparison.OrdinalIgnoreCase) ||
                      value.Equals("application/json; charset=utf-8", StringComparison.OrdinalIgnoreCase) ||
                      value.Equals("application/json;charset=utf-8", StringComparison.OrdinalIgnoreCase);
        return contentType ? 0 : 415;
    }
}
