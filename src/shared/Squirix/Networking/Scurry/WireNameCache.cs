using System;
using System.Text;
using System.Threading;

namespace Squirix.Networking.Scurry;

/// <summary>Remembers the last short cache name and key decoded on one connection.</summary>
internal sealed class WireNameCache
{
    private string? _last;
    private string? _lastKey;

    internal string? Find(ReadOnlySpan<byte> bytes, bool key)
    {
        var last = key ? Volatile.Read(ref _lastKey) : Volatile.Read(ref _last);
        return last != null && bytes.Length == last.Length && Ascii.Equals(bytes, last) ? last : null;
    }

    internal void Remember(string name, bool key)
    {
        if (name.Length > 128)
            return;

        if (key)
            Volatile.Write(ref _lastKey, name);
        else
            Volatile.Write(ref _last, name);
    }
}
