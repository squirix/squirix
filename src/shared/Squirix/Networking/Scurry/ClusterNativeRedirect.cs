using System;
using System.IO;

namespace Squirix.Networking.Scurry;

/// <summary>The committed routing coordinates of a native operation rejected before execution.</summary>
internal sealed class ClusterNativeRedirect : WireMessage
{
    internal const string Detail = "cluster_route_changed";
    internal const string ExpiryNotStarted = "cluster_expiry_not_started";
    internal const string LeaderChanged = "replica_leader_changed";
    internal const string NoLeaderAuthority = "Replica group has no leader with authority on this node; nothing was read or written.";
    internal const string NoWriteMajority = "Replica group has no verified write majority; nothing was written.";
    internal const string ReadIndexUnapplied = "read_index_unapplied";
    internal const string ReadQuorumUnconfirmed = "read_quorum_unconfirmed";
    internal const string Retry = "range_transfer_in_progress";
    internal const string RouteUnavailable = "cluster_route_unavailable";
    internal const string Trailer = "squirix-cluster-redirect";
    internal const string WindowRefused = "operation_window_not_started";

    internal static WireParser<ClusterNativeRedirect> Parser { get; } = new(Read);

    internal required string Address { get; init; }

    internal required ClusterDirectHint Hint { get; init; }

    internal static bool IsKnownRefusal(string? detail) =>
        string.Equals(detail, Detail, StringComparison.Ordinal) ||
        string.Equals(detail, ExpiryNotStarted, StringComparison.Ordinal) ||
        string.Equals(detail, LeaderChanged, StringComparison.Ordinal) ||
        string.Equals(detail, NoLeaderAuthority, StringComparison.Ordinal) ||
        string.Equals(detail, NoWriteMajority, StringComparison.Ordinal) ||
        string.Equals(detail, ReadIndexUnapplied, StringComparison.Ordinal) ||
        string.Equals(detail, ReadQuorumUnconfirmed, StringComparison.Ordinal) ||
        string.Equals(detail, Retry, StringComparison.Ordinal) ||
        string.Equals(detail, RouteUnavailable, StringComparison.Ordinal) ||
        string.Equals(detail, WindowRefused, StringComparison.Ordinal);

    internal override void Encode(ref WireWriter writer)
    {
        if (Hint.Range is not { } range)
            throw new InvalidDataException("A native route requires range coordinates.");
        writer.Byte(2);
        writer.Text(Hint.GroupId);
        writer.Unsigned(Hint.Epoch);
        writer.Unsigned(Hint.Term);
        writer.Boolean(Hint.Asking);
        range.Encode(ref writer);
        writer.Text(Address);
    }

    private static ClusterNativeRedirect Read(ref WireReader reader)
    {
        if (reader.Byte() != 2)
            throw new InvalidDataException("Unsupported native cluster redirect version.");

        var hint = new ClusterDirectHint(reader.Text(), reader.Unsigned(), reader.Unsigned(), reader.Boolean());
        hint = hint with { Range = NativeRangeStamp.Read(ref reader, hint.Asking) };
        var address = reader.Text();
        var valid = hint.Epoch != 0 && hint.Term >= 2 && Guid.TryParseExact(hint.GroupId, "N", out var group) && group != Guid.Empty &&
                    Uri.TryCreate(address, UriKind.Absolute, out var uri) && string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal) && uri.UserInfo.Length == 0 &&
                    uri.AbsolutePath.Length == 1 && uri.Query.Length == 0 && uri.Fragment.Length == 0;
        return valid ? new ClusterNativeRedirect { Hint = hint, Address = address } : throw new InvalidDataException("Invalid native cluster redirect.");
    }
}
