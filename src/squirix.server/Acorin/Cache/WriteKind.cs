namespace Squirix.Server.Acorin.Cache;

/// <summary>Specifies how a write is admitted and whether its eviction is already decided.</summary>
internal enum WriteKind
{
    /// <summary>Inserts or updates an entry.</summary>
    Set = 0,

    /// <summary>Inserts only when the entry is absent.</summary>
    TryAdd = 1,

    /// <summary>Restores a journal or snapshot entry without write admission checks.</summary>
    Recovery = 2,

    /// <summary>Updates only when the entry is live.</summary>
    TryReplace = 3,

    /// <summary>Inserts or updates using the eviction decision in the journal.</summary>
    JournaledSet = 4,

    /// <summary>Inserts only when absent, using the eviction decision in the journal.</summary>
    JournaledTryAdd = 5,
}
