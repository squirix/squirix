namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Commands accepted by the replicated metadata state machine.</summary>
internal enum CatalogOperation
{
    /// <summary>Creates the initial catalog from a checked genesis manifest.</summary>
    Genesis = 1,

    /// <summary>Admits an authenticated peer before the placement controller may use it.</summary>
    Admit = 2,
}
