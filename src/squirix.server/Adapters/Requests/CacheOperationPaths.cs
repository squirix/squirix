using System.Runtime.CompilerServices;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Adapters.Requests;

internal static class CacheOperationPaths
{
    private const string ApiPath = "/squirix.cache.v2.SquirixCacheService/";

    private static readonly string[] OperationPaths =
    [
        ApiPath + nameof(BinaryOperation.Unspecified),
        ApiPath + nameof(BinaryOperation.SetEntry),
        ApiPath + nameof(BinaryOperation.GetEntry),
        ApiPath + nameof(BinaryOperation.GetValue),
        ApiPath + nameof(BinaryOperation.Remove),
        ApiPath + nameof(BinaryOperation.TryAddEntry),
        ApiPath + nameof(BinaryOperation.Touch),
        ApiPath + nameof(BinaryOperation.RemoveExpiration),
        ApiPath + nameof(BinaryOperation.Update),
        ApiPath + nameof(BinaryOperation.GetExpiration),
        ApiPath + nameof(BinaryOperation.GetOrAdd),
        ApiPath + nameof(BinaryOperation.SetDistributed),
        ApiPath + nameof(BinaryOperation.GetDistributed),
        ApiPath + nameof(BinaryOperation.RefreshDistributed),
        ApiPath + nameof(BinaryOperation.ClusterTopology),
        ApiPath + nameof(BinaryOperation.ClusterCall),
        ApiPath + nameof(BinaryOperation.ClusterScan),
        ApiPath + nameof(BinaryOperation.AtomicRemove),
        ApiPath + nameof(BinaryOperation.ClusterRead),
        ApiPath + nameof(BinaryOperation.ClusterCommand),
        ApiPath + nameof(BinaryOperation.ClusterEvents),
    ];

    internal static string Get(BinaryOperation operation) => Get(Unsafe.BitCast<BinaryOperation, int>(operation));

    internal static string Get(int operationId) => operationId >= 0 && operationId < OperationPaths.Length ? OperationPaths[operationId] : OperationPaths[0];
}
