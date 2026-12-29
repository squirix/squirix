using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
using Squirix.Server.Node.Services;
#endif

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>An opaque page position. It retains neither the checkpoint nor the server.</summary>
public sealed class ContinuationToken
{
    [JsonConstructor]
    internal ContinuationToken()
    {
    }

#if SQUIRIX_SERVER
    internal ContinuationToken(Guid clusterId, ulong revision, ClusterCollection collection, PageQuery query, int position)
    {
        ClusterId = clusterId;
        Revision = revision;
        Collection = collection;
        OwnerGroupId = query.OwnerGroupId;
        Confirmed = query.Confirmed;
        Position = position;
        Limit = query.Limit;
        OperationKind = query.OperationKind;
        OperationId = query.OperationId;
        TargetGroupId = query.TargetGroupId;
    }
#endif

    [JsonInclude]
    internal Guid ClusterId { get; init; }

    [JsonInclude]
    internal ulong Revision { get; init; }

#if SQUIRIX_SERVER
    [JsonInclude]
    internal ClusterCollection Collection { get; init; }
#else
    [JsonInclude]
    internal int Collection { get; init; }

    internal string? Source { get; set; }
#endif

    [JsonInclude]
    internal Guid? OwnerGroupId { get; init; }

    [JsonInclude]
    internal bool Confirmed { get; init; }

    [JsonInclude]
    internal OperationKind? OperationKind { get; init; }

    [JsonInclude]
    internal Guid? OperationId { get; init; }

    [JsonInclude]
    internal Guid? TargetGroupId { get; init; }

    [JsonInclude]
    internal int Limit { get; init; }

    [JsonInclude]
    internal int Position { get; init; }

    /// <summary>Continues with the original identity, revision, filters, consistency mode and page size.</summary>
    /// <returns>A query for the next page.</returns>
    public PageQuery ToQuery() => new()
    {
        ExpectedClusterId = ClusterId,
        ExpectedCatalogRevision = Revision,
        Confirmed = Confirmed,
        OwnerGroupId = OwnerGroupId,
        OperationKind = OperationKind,
        OperationId = OperationId,
        TargetGroupId = TargetGroupId,
        Continuation = this,
        Limit = Limit,
    };
}
