namespace Squirix.Transport.Wire;

/// <summary>Limits and stable failure details for a catalog-fenced cluster scan.</summary>
internal static class ClusterScanContract
{
    internal const int MaximumPageSize = 256;
    internal const string RevisionChangedDetail = "Cluster scan cursor belongs to an earlier catalog revision.";
    internal const string TransferActiveDetail = "Cluster scan is unavailable while slot transfer is active.";
}
