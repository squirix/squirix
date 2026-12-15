using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A bounded, half-open reservation of adjacent Redis slots.</summary>
/// <param name="Start">The first included slot.</param>
/// <param name="End">The first excluded slot.</param>
[Immutable]
internal sealed record CatalogTransferRange(int Start, int End)
{
    internal const int MaximumLength = 256;

    internal bool IsValid() => Start >= 0 && End <= RedisHashSlot.Count && End > Start && End - Start <= MaximumLength;

    internal bool Contains(int slot) => slot >= Start && slot < End;
}
