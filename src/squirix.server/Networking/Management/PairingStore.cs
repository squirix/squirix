using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.Networking.Management;

/// <summary>Serializes local issuance, redemption and revocation across server processes.</summary>
internal sealed class PairingStore
{
    private const UnixFileMode DirectoryMode = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;
    private readonly TimeProvider _clock;
    private readonly string _directory;
    private readonly string _origin;

    internal PairingStore(string directory, string origin, TimeProvider clock)
    {
        if (!Uri.TryCreate(origin, UriKind.Absolute, out var uri) || !string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal) || uri.UserInfo.Length != 0 ||
            !string.Equals(uri.AbsolutePath, "/", StringComparison.Ordinal) || uri.Query.Length != 0 || uri.Fragment.Length != 0 ||
            (!string.Equals(origin, uri.GetLeftPart(UriPartial.Authority), StringComparison.OrdinalIgnoreCase) && !string.Equals(
                origin,
                uri.GetLeftPart(UriPartial.Authority) + "/",
                StringComparison.OrdinalIgnoreCase)))
            throw new InvalidOperationException("Pairing requires an HTTPS origin.");
        _clock = clock;
        _directory = Path.GetFullPath(directory);
        _origin = uri.GetLeftPart(UriPartial.Authority);
        ValidateDirectory();
    }

    internal static PairingStore? FromEnvironment()
    {
        var directory = Environment.GetEnvironmentVariable("SQUIRIX_PAIRING_DIRECTORY");
        var origin = Environment.GetEnvironmentVariable("SQUIRIX_PAIRING_ORIGIN");
        return directory == null && origin == null ? null : new PairingStore(Required(directory), Required(origin), TimeProvider.System);
    }

    internal static bool IsSecret(string value)
    {
        if (value.Length != 64)
            return false;
        foreach (var character in value)
        {
            if (character is not (>= '0' and <= '9') and not (>= 'a' and <= 'f'))
                return false;
        }

        return true;
    }

    internal bool Authenticate(string credential)
    {
        if (!IsSecret(credential))
            return false;
        using var guard = Acquire(true);
        var state = Read();
        for (var i = 1; i < state.Count; i++)
        {
            var parts = state[i].Split(' ');
            if (parts.Length == 2 && Matches(parts[1], credential))
                return true;
        }

        return false;
    }

    internal string Issue()
    {
        using var guard = Acquire();
        var state = Read();
        if (state.Count >= 65)
            throw new InvalidOperationException("Revoke a monitoring grant before issuing another link.");
        var ticket = Secret();
        state[0] = Hash(ticket) + " " + _clock.GetUtcNow().AddSeconds(300).ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        Write(state);
        return _origin + "/#pair=" + ticket;
    }

    internal string[] List()
    {
        using var guard = Acquire(true);
        var state = Read();
        var result = new string[state.Count - 1];
        for (var i = 1; i < state.Count; i++)
            result[i - 1] = state[i].Split(' ')[0];
        return result;
    }

    internal string? Redeem(string ticket)
    {
        if (!IsSecret(ticket))
            return null;
        using var guard = Acquire();
        var state = Read();
        var parts = state[0].Split(' ');
        if (parts.Length != 2 || !Matches(parts[0], ticket) || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var expiry) ||
            _clock.GetUtcNow().ToUnixTimeSeconds() >= expiry || state.Count >= 65)
            return null;
        var credential = Secret();
        state[0] = "-";
        state.Add(Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture) + " " + Hash(credential));
        Write(state);
        return credential;
    }

    internal bool Revoke(string id)
    {
        using var guard = Acquire();
        var state = Read();
        for (var i = 1; i < state.Count; i++)
        {
            if (!state[i].StartsWith(id + " ", StringComparison.Ordinal))
                continue;
            state.RemoveAt(i);
            Write(state);
            return true;
        }

        return false;
    }

    private static string Hash(string value) => Convert.ToHexStringLower(SHA256.HashData(Encoding.ASCII.GetBytes(value)));

    private static bool Matches(string verifier, string value) => IsSecret(verifier) && CryptographicOperations.FixedTimeEquals(
        Convert.FromHexString(verifier),
        SHA256.HashData(Encoding.ASCII.GetBytes(value)));

    private static string MissingConfiguration() => throw new InvalidOperationException("Both pairing directory and HTTPS origin are required.");

    private static string Required(string? value) => string.IsNullOrEmpty(value) ? MissingConfiguration() : value;

    private static string Secret() => Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32));

    private static bool ValidLine(string line, int index)
    {
        if (index == 0 && string.Equals(line, "-", StringComparison.Ordinal))
            return true;
        var parts = line.Split(' ');
        return parts.Length == 2 && (index == 0
            ? IsSecret(parts[0]) && long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out _)
            : Guid.TryParseExact(parts[0], "N", out _) && IsSecret(parts[1]));
    }

    private SafeFileHandle Acquire(bool readOnly = false)
    {
        ValidateDirectory();
        return File.OpenHandle(
            Path.Join(_directory, "pairing.lock"),
            FileMode.OpenOrCreate,
            readOnly ? FileAccess.Read : FileAccess.ReadWrite,
            readOnly ? FileShare.Read : FileShare.None);
    }

    private List<string> Read()
    {
        var path = Path.Join(_directory, "pairing.state");
        if (!File.Exists(path))
            return ["-"];
        using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        var length = RandomAccess.GetLength(handle);
        if (length is < 1 or > 8192)
            throw new InvalidOperationException("Invalid pairing state.");
        Span<byte> bytes = stackalloc byte[8192];
        var count = 0;
        while (count < length)
        {
            var read = RandomAccess.Read(handle, bytes.Slice(count, int.CreateChecked(length) - count), count);
            if (read == 0)
                throw new InvalidOperationException("Incomplete pairing state.");
            count += read;
        }

        if (bytes[count - 1] != 10)
            throw new InvalidOperationException("Invalid pairing state.");
        var lines = Encoding.ASCII.GetString(bytes[..(count - 1)]).Split('\n');
        if (lines.Length is < 1 or > 65)
            throw new InvalidOperationException("Invalid pairing state.");
        for (var i = 0; i < lines.Length; i++)
        {
            if (!ValidLine(lines[i], i))
                throw new InvalidOperationException("Invalid pairing state.");
        }

        return [.. lines];
    }

    private void ValidateDirectory()
    {
        if (OperatingSystem.IsWindows())
            throw new PlatformNotSupportedException("Pairing storage requires a private Unix directory.");
        var info = new DirectoryInfo(_directory);
        if (!info.Exists || info.LinkTarget != null || File.GetUnixFileMode(_directory) != DirectoryMode)
            throw new InvalidOperationException("Pairing storage must be an existing owner-only directory (0700).");
    }

    private void Write(List<string> state)
    {
        // The exclusive store lock also protects readers. An interrupted write fails closed.
        using var handle = File.OpenHandle(Path.Join(_directory, "pairing.state"), FileMode.OpenOrCreate, FileAccess.Write, FileShare.None);
        var bytes = Encoding.ASCII.GetBytes(string.Join('\n', state) + "\n");
        RandomAccess.Write(handle, bytes, 0);
        RandomAccess.SetLength(handle, bytes.Length);
        RandomAccess.FlushToDisk(handle);
    }
}
