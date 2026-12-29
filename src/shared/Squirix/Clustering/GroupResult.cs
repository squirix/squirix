using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a confirmed group read.</summary>
public sealed class GroupResult
{
    [JsonConstructor]
    internal GroupResult(ReadStatus status, ReplicaGroup? group = null)
    {
        Status = status;
        Group = group;
    }

    /// <summary>Gets the catalog read outcome.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the requested group is available.</summary>
    [MemberNotNullWhen(true, nameof(Group))]
    public bool IsSuccess => Group != null;

    /// <summary>Gets the requested group on success.</summary>
    public ReplicaGroup? Group { get; }
}
