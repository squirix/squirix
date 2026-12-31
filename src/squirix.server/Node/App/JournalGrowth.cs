using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Node.App;

/// <summary>The executor returns a provisional charge once on abort or after the apply attempt.</summary>
[Immutable]
internal readonly struct JournalGrowth
{
    private readonly Action<long>? _release;
    private readonly long _bytes;

    internal JournalGrowth(Action<long> release, long bytes)
    {
        _release = release;
        _bytes = bytes;
    }

    internal void Release() => _release?.Invoke(_bytes);
}
