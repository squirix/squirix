namespace Squirix.Server.Cluster.Dynamic;

/// <summary>The catalog operations that order a slot transfer independently from data-group execution.</summary>
internal enum CatalogTransferAction
{
    /// <summary>Reserves a slot at the expected owner and epoch.</summary>
    Claim = 1,

    /// <summary>Fixes the next interval and allocates its attempt ID.</summary>
    BeginBatch = 2,

    /// <summary>Commits an interval with durable participant evidence.</summary>
    Decide = 3,

    /// <summary>Commits the abort of an undecided interval.</summary>
    AbortBatch = 4,

    /// <summary>Records that the source applied the committed abort.</summary>
    ObserveAbort = 5,

    /// <summary>Completes an activated interval after the source has retired and released it.</summary>
    ObserveActivation = 6,

    /// <summary>Releases a claim after abort without an activated interval.</summary>
    Cancel = 7,

    /// <summary>Publishes the activated interval while the source still owes durable cleanup.</summary>
    PublishActivation = 8,
}
