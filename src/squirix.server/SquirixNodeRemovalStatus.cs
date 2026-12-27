using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>Progress of a local node removal request observed on the current catalog leader.</summary>
public sealed class SquirixNodeRemovalStatus
{
    internal SquirixNodeRemovalStatus(string stage, string reason, int remainingGroups, ulong revision)
    {
        Stage = stage;
        Reason = reason;
        RemainingGroups = remainingGroups;
        Revision = revision;
    }

    /// <summary>Gets the outstanding action or the preflight refusal.</summary>
    public string Reason { get; }

    /// <summary>Gets the number of unconfirmed replacements including the metadata group.</summary>
    public int RemainingGroups { get; }

    /// <summary>Gets the observed catalog revision, or the original retirement revision for a completed request.</summary>
    public ulong Revision { get; }

    /// <summary>Gets the stage. Only Removed confirms that the identity is permanently excluded.</summary>
    public string Stage { get; }

    internal static SquirixNodeRemovalStatus Observe(CatalogCheckpoint state, CatalogRemovalRequest request, CatalogRemovalRequest.Refusal result)
    {
        if (result != CatalogRemovalRequest.Refusal.None)
        {
            var retry = result is CatalogRemovalRequest.Refusal.RevisionChanged or CatalogRemovalRequest.Refusal.CatalogNotReady;
            return new SquirixNodeRemovalStatus(retry ? "Waiting" : "Refused", System.Enum.GetName(result) ?? "Unknown", 0, state.Revision);
        }

        foreach (var item in state.Membership!.Retirements)
        {
            if (item.Removal.Request == request)
                return new SquirixNodeRemovalStatus("Removed", string.Empty, 0, item.Revision);
        }

        return state.Ranges!.Metadata.Removal!.Progress(state);
    }
}
