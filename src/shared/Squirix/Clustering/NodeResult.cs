using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a confirmed node read.</summary>
public sealed class NodeResult
{
    [JsonConstructor]
    internal NodeResult(ReadStatus status, Member? member = null)
    {
        Status = status;
        Member = member;
    }

    /// <summary>Gets the catalog read outcome.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the requested member is available.</summary>
    [MemberNotNullWhen(true, nameof(Member))]
    public bool IsSuccess => Member != null;

    /// <summary>Gets the requested member on success.</summary>
    public Member? Member { get; }
}
