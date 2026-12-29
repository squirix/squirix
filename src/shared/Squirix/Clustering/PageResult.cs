using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

#pragma warning disable ZA0901 // RangesResult derives from the closed PageResult<KeyRange> type.
/// <summary>Catalog identity, consistency and traversal state for a page read.</summary>
/// <typeparam name="T">The type of each item on the page.</typeparam>
public partial class PageResult<T>
#pragma warning restore ZA0901
{
    /// <summary>Gets the page contents, or null when the read failed.</summary>
    [JsonInclude]
    public IReadOnlyList<T>? Items { get; internal init; }

    /// <summary>Gets a value indicating whether the page is available.</summary>
    [MemberNotNullWhen(true, nameof(Items))]
    public bool IsSuccess => Items != null;

    /// <summary>Gets the outcome of the page read.</summary>
    [JsonInclude]
    public ReadStatus Status { get; internal init; }

    /// <summary>Gets the persistent cluster identity when a checkpoint was available.</summary>
    [JsonInclude]
    public Guid? ClusterId { get; internal init; }

    /// <summary>Gets the applied revision, including the current revision on a conflict.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the server confirmed this page's catalog facts through a quorum barrier.</summary>
    [JsonInclude]
    public bool IsConfirmed { get; internal init; }

    /// <summary>Gets the next position, or null at the end or on refusal.</summary>
    [JsonInclude]
    public ContinuationToken? Continuation { get; internal init; }
}
