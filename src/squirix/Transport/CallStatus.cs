using System;
using Squirix.Networking.Scurry;

namespace Squirix.Transport;

internal readonly record struct CallStatus(
    CacheTransportStatusCode Code,
    string Detail,
    Exception? Cause = null,
    bool PayloadTooLarge = false,
    ClusterNativeRedirect? Redirect = null)
{
    /// <summary>Gets a value indicating whether the owner or forwarding peer refused this attempt before execution.</summary>
    internal bool IsAuthorityRefusal =>
        Code == CacheTransportStatusCode.Unavailable && (string.Equals(Detail, ClusterNativeRedirect.NoWriteMajority, StringComparison.Ordinal) ||
                                                         string.Equals(Detail, ClusterNativeRedirect.NoLeaderAuthority, StringComparison.Ordinal) || string.Equals(
                                                             Detail,
                                                             ClusterNativeRedirect.LeaderChanged,
                                                             StringComparison.Ordinal));

    internal bool IsClockRefusal => Code == CacheTransportStatusCode.Unavailable && string.Equals(Detail, ClusterNativeRedirect.ExpiryNotStarted, StringComparison.Ordinal);

    internal bool IsRouteRefusal => Redirect != null || string.Equals(Detail, ClusterNativeRedirect.RouteUnavailable, StringComparison.Ordinal);

    internal bool IsUnavailableOrRedirect => Code == CacheTransportStatusCode.Unavailable || Redirect != null;

    internal bool IsWindowRefusal => Code == CacheTransportStatusCode.FailedPrecondition && string.Equals(Detail, ClusterNativeRedirect.WindowRefused, StringComparison.Ordinal);
}
