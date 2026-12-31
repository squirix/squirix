using System.Threading.Tasks;

namespace Squirix.Server.Core;

/// <summary>Reads policy membership without fetching a value or changing its recency.</summary>
internal interface ICapacityPolicy
{
    ValueTask<(long? Member, long Version, bool Expiring, int Free)> InspectCapacityAsync(CacheKey key);

    CacheKey? SelectCapacityVictim(CacheKey key);
}
