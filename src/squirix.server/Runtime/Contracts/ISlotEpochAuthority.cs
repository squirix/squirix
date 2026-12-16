using System;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Verifies newer committed authority for keys that a local replica group previously retired.</summary>
internal interface ISlotEpochAuthority
{
    /// <summary>Checks the source placement before replaying an activation without an open local source log.</summary>
    /// <param name="source">The source group of the handoff.</param>
    /// <param name="decisionIndex">The catalog revision that authorized activation.</param>
    /// <returns>True for a local assignment, false for a remote group, or null until placement is known.</returns>
    bool? IsSourceAssignedLocally(Guid source, ulong decisionIndex);

    /// <summary>Checks whether this key is served by the given group at an epoch greater than the retained fence.</summary>
    /// <param name="group">The local replica group's storage identifier.</param>
    /// <param name="cache">The canonical namespace.</param>
    /// <param name="key">The exact key.</param>
    /// <param name="slot">The Redis slot of the key.</param>
    /// <param name="epoch">The epoch covered by the source fence.</param>
    /// <returns>Whether the current committed catalog assigns this exact key to the group at a later epoch.</returns>
    bool ServesAfter(string group, string cache, string key, int slot, ulong epoch);

    /// <summary>Checks whether the target already serves this source effect while retirement is pending.</summary>
    /// <param name="source">The group replaying its committed history.</param>
    /// <param name="index">The source log position of the effect.</param>
    /// <param name="cache">The canonical namespace.</param>
    /// <param name="key">The exact key.</param>
    /// <returns>True only for an effect preceding the published interval's freeze.</returns>
    bool IsPublishedSource(Guid source, ulong index, string cache, string key);

    /// <summary>Checks whether the published key map covers an activated interval or a newer generation.</summary>
    /// <param name="intent">The interval activated by the target log.</param>
    /// <param name="decisionIndex">The catalog decision authorizing activation.</param>
    /// <returns>Whether a snapshot walk can use the published ownership map.</returns>
    bool HasPublishedActivation(HandoffInterval intent, ulong decisionIndex);

    /// <summary>Checks the pending activation decision or the resulting generation of the exact key.</summary>
    /// <param name="intent">The interval being activated.</param>
    /// <param name="decisionIndex">The catalog index authorizing the activation.</param>
    /// <param name="cache">The canonical namespace.</param>
    /// <param name="key">The exact key.</param>
    /// <returns>True for the active generation, false for a superseded generation, or null until the catalog confirms the decision.</returns>
    bool? CanApplyActivation(HandoffInterval intent, ulong decisionIndex, string cache, string key);
}
