using System;
using Squirix.Server.Core;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>A catalog reservation for unused capacity, scoped to stable data configurations.</summary>
/// <param name="Attempt">Unique reservation identifier.</param>
/// <param name="Cache">Canonical cache name.</param>
/// <param name="Donor">Group offering unused capacity.</param>
/// <param name="Recipient">Group receiving capacity.</param>
/// <param name="Units">Number of units to transfer.</param>
/// <param name="DonorConfiguration">Donor membership configuration.</param>
/// <param name="RecipientConfiguration">Recipient membership configuration.</param>
/// <param name="DonorRevision">Expected donor grant revision.</param>
/// <param name="RecipientRevision">Expected recipient grant revision.</param>
internal sealed record RangeGrantIntent(
    Guid Attempt,
    string Cache,
    Guid Donor,
    Guid Recipient,
    int Units,
    ulong DonorConfiguration,
    ulong RecipientConfiguration,
    ulong DonorRevision,
    ulong RecipientRevision)
{
    internal bool IsValid()
    {
        return ValidId(Attempt) && ValidId(Donor) && ValidId(Recipient) &&
            Donor != Recipient && Units > 0 &&
            DonorConfiguration is > 0 and < ulong.MaxValue && RecipientConfiguration is > 0 and < ulong.MaxValue &&
            DonorRevision < int.MaxValue && RecipientRevision < int.MaxValue &&
            ServerCacheName.TryParsePublic(Cache, out var canonical) && string.Equals(canonical, Cache, StringComparison.Ordinal);

        static bool ValidId(Guid id)
        {
            return id != Guid.Empty && id != Guid.AllBitsSet;
        }
    }
}
