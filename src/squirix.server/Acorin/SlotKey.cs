using Squirix.Server.Core;

namespace Squirix.Server.Acorin;

/// <summary>Internal key representation stored with Acorin slot payloads.</summary>
/// <param name="Namespace">Cache namespace.</param>
/// <param name="Key">Key within the namespace.</param>
internal readonly record struct SlotKey(string Namespace, string Key)
{
    public static implicit operator SlotKey(CacheKey key)
    {
        return new SlotKey(key.Namespace, key.Key);
    }

    public static implicit operator CacheKey(SlotKey key)
    {
        return new CacheKey(key.Namespace, key.Key);
    }
}
