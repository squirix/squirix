using Squirix.Networking.Scurry;

namespace Squirix.Server.Errors;

/// <summary>Shared validation and stable detail strings for mutating RPC idempotency.</summary>
internal static class RpcMutationContracts
{
    /// <summary>Stable detail for <c language="csharp">operation_id</c> values that are not 32 lowercase hex characters.</summary>
    internal const string OperationIdInvalidFormatDetail = "operation_id must be 32 lowercase hex characters (UUID without hyphens).";

    /// <summary>Stable detail for missing <c language="csharp">operation_id</c> on mutating RPCs.</summary>
    internal const string OperationIdRequiredDetail = "operation_id is required for mutating cache RPCs.";

    /// <summary>Stable detail for <c language="csharp">operation_id</c> values that exceed <see cref="OperationIdLength" />.</summary>
    internal const string OperationIdTooLongDetail = "operation_id exceeds the maximum length of 32 characters.";

    /// <summary>Maximum allowed length of <c language="csharp">operation_id</c> on mutating RPCs.</summary>
    internal const int OperationIdLength = 32;

    /// <summary>Requires a non-empty operation identifier and returns the normalized value.</summary>
    /// <param name="operationId">The operation identifier from the transport request.</param>
    /// <returns>The normalized operation identifier.</returns>
    /// <exception cref="ServerCallException">When <paramref name="operationId" /> is missing, too long, or invalid.</exception>
    internal static string RequireOperationId(string? operationId) => operationId switch
    {
        _ when string.IsNullOrWhiteSpace(operationId) => throw ServerOpContract.OperationIdRequired().ToServerCallException(),
        _ when operationId.Length > OperationIdLength => throw ServerOpContract.OperationIdTooLong().ToServerCallException(),
        _ when !IsLowercaseHexOperationId(operationId) => throw ServerOpContract.OperationIdInvalidFormat().ToServerCallException(),
        _ => operationId,
    };

    private static bool IsLowercaseHexOperationId(string operationId)
    {
        if (operationId.Length != OperationIdLength)
            return false;

        foreach (var c in operationId)
        {
            if (c is (>= '0' and <= '9') or (>= 'a' and <= 'f'))
                continue;

            return false;
        }

        return true;
    }
}
