using System;
using System.Text.Json.Serialization.Metadata;
using Squirix.Networking.Scurry;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

internal static class ClusterPayload
{
    internal const int ResultLimit = 8 * 1024 * 1024;

    internal static BinaryOperation Operation(ClusterMethod method) => method switch
    {
        ClusterMethod.Watch => BinaryOperation.ClusterEvents,
        ClusterMethod.SetNodeLimits or ClusterMethod.RemoveNode or (>= ClusterMethod.SetPlacementPolicy and <= ClusterMethod.TransferLeadership) => BinaryOperation.ClusterCommand,
        _ => BinaryOperation.ClusterRead,
    };

    internal static JsonTypeInfo<T> Type<T>() => ClusterJson.Default.GetTypeInfo(typeof(T)) is JsonTypeInfo<T> type
        ? type
        : throw new InvalidOperationException("Unsupported cluster payload type.");
}
