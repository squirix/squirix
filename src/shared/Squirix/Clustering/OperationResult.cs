using System;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>The result of a single read-only operation lookup.</summary>
public sealed partial class OperationResult
{
    internal OperationResult(ReadStatus status)
    {
        Status = status;
    }

    internal OperationResult(PageResult<Operation> page)
    {
        ClusterId = page.ClusterId;
        CatalogRevision = page.CatalogRevision;
        IsConfirmed = page.IsConfirmed;
        Status = page.Status;
        if (page.IsConfirmed && page.Items is [var match] && page.Continuation == null)
            Operation = match;
        else if (page.IsSuccess)
            Status = ReadStatus.OperationUnknown;
    }

    /// <summary>Gets the read outcome. Missing evidence does not establish rejection.</summary>
    [JsonInclude]
    public ReadStatus Status { get; internal init; }

    /// <summary>Gets a value indicating whether the operation was found.</summary>
    [MemberNotNullWhen(true, nameof(Operation))]
    public bool IsSuccess => Operation != null;

    /// <summary>Gets the cluster whose checkpoint was inspected.</summary>
    [JsonInclude]
    public Guid? ClusterId { get; internal init; }

    /// <summary>Gets the applied revision when available.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the catalog leader confirmed the lookup through a quorum barrier, even if the operation was unknown.</summary>
    [JsonInclude]
    public bool IsConfirmed { get; internal init; }

    /// <summary>Gets the retained operation, or null if unavailable.</summary>
    [JsonInclude]
    public Operation? Operation { get; internal init; }
}
