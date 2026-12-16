using System;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Networking.Scurry;

/// <summary>The committed routing coordinates of a native operation rejected before execution.</summary>
internal sealed class ClusterNativeRedirect : WireMessage
{
    internal const string Detail = "cluster_route_changed";
    internal const string Retry = "slot_transfer_in_progress";
    internal const string ExpiryNotStarted = "cluster_expiry_not_started";
    internal const string RouteUnavailable = "cluster_route_unavailable";
    internal const string Trailer = "squirix-cluster-redirect";

    internal static WireParser<ClusterNativeRedirect> Parser { get; } = new(Read);

    internal required uint Slot { get; init; }

    internal required ClusterDirectHint Hint { get; init; }

    internal required string Address { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        writer.Byte(1);
        writer.UInt32(Slot);
        writer.Text(Hint.GroupId);
        writer.Unsigned(Hint.Epoch);
        writer.Unsigned(Hint.Term);
        writer.Boolean(Hint.Asking);
        writer.Text(Address);
    }

    private static ClusterNativeRedirect Read(ref WireReader reader)
    {
        if (reader.Byte() != 1)
            throw new InvalidDataException("Unsupported native cluster redirect version.");

        var slot = reader.UInt32();
        var hint = new ClusterDirectHint(reader.Text(), reader.Unsigned(), reader.Unsigned(), reader.Boolean());
        var address = reader.Text();
        var valid = slot < RedisHashSlot.Count && hint.Epoch != 0 && hint.Term >= 2 &&
            Guid.TryParseExact(hint.GroupId, "N", out _) && Uri.TryCreate(address, UriKind.Absolute, out var uri) &&
            string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal) && uri.UserInfo.Length == 0 &&
            uri.AbsolutePath.Length == 1 && uri.Query.Length == 0 && uri.Fragment.Length == 0;
        return valid
            ? new ClusterNativeRedirect { Slot = slot, Hint = hint, Address = address }
            : throw new InvalidDataException("Invalid native cluster redirect.");
    }
}
