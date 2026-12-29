using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class ConfirmedTopology
{
    [JsonConstructor]
    internal ConfirmedTopology(Topology source)
    {
        if (source is not { CatalogRevision: { } revision, RangeMapRevision: { } map, MetadataGroup: { } metadata })
            throw new System.Text.Json.JsonException("Incomplete confirmed topology.");

        Source = source;
        CatalogRevision = revision;
        RangeMapRevision = map;
        MetadataGroup = metadata;
    }
}
