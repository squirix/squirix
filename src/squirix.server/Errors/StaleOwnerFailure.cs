using System.Globalization;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Errors;

/// <summary>Builds the failure that refuses an operation on a key owned by another node.</summary>
internal static class StaleOwnerFailure
{
    /// <summary>Creates the stale-owner failure.</summary>
    /// <param name="owner">The node that owns the key.</param>
    /// <param name="self">This node.</param>
    /// <returns><see cref="FrameStatus.FailedPrecondition" /> with the stale-owner trailer.</returns>
    internal static ServerCallException Create(string owner, string self) => CreateRefusal(Detail(owner, self), StaleOwnerMarkers.StaleOwnerErrorCodeValue, null, 0);

    /// <summary>Creates the stale-owner failure that names the elected leader of the key's group as a hint.</summary>
    /// <param name="leader">The node this node knows as the leader of the group.</param>
    /// <param name="self">This node.</param>
    /// <param name="leaderTerm">The term of that leader.</param>
    /// <returns><see cref="FrameStatus.FailedPrecondition" /> with the stale-owner trailer and the leader hint trailers.</returns>
    internal static ServerCallException Create(string leader, string self, ulong leaderTerm) => CreateRefusal(
        Detail(leader, self),
        StaleOwnerMarkers.StaleOwnerErrorCodeValue,
        leader,
        leaderTerm);

    internal static ServerCallException CreateRefusal(string detail, string code, string? leader, ulong term)
    {
        var error = new BinaryCallError { Detail = detail };
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = StaleOwnerMarkers.ErrorCodeMetadataKey, Text = code });
        if (string.IsNullOrEmpty(leader) || !IsPrintableLeader(leader))
            return new ServerCallException(FrameStatus.FailedPrecondition, error);
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = StaleOwnerMarkers.LeaderNodeIdMetadataKey, Text = leader });
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = StaleOwnerMarkers.LeaderTermMetadataKey, Text = term.ToString(CultureInfo.InvariantCulture) });
        return new ServerCallException(FrameStatus.FailedPrecondition, error);
    }

    private static string Detail(string owner, string self) => $"Key is owned by '{owner}', not current node '{self}'.";

    private static bool IsPrintableLeader(string leader)
    {
        foreach (var character in leader)
        {
            if (character is < ' ' or > '~')
                return false;
        }

        return true;
    }
}
