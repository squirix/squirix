namespace Squirix.Server.Runtime.Contracts;

/// <summary>Verifies newer committed authority for keys that a local replica group previously retired.</summary>
internal interface ISlotEpochAuthority
{
    /// <summary>Checks whether this key is served by the given group at an epoch greater than the retained fence.</summary>
    /// <param name="group">The local replica group's storage identifier.</param>
    /// <param name="cache">The canonical namespace.</param>
    /// <param name="key">The exact key.</param>
    /// <param name="slot">The Redis slot of the key.</param>
    /// <param name="epoch">The epoch covered by the source fence.</param>
    /// <returns>Whether the current committed catalog assigns this exact key to the group at a later epoch.</returns>
    bool ServesAfter(string group, string cache, string key, int slot, ulong epoch);
}
