using System;
using Squirix.Networking.Scurry;

namespace Squirix.Transport;

internal readonly record struct CallStatus(CacheTransportStatusCode Code, string Detail, Exception? Cause = null, bool PayloadTooLarge = false, ClusterNativeRedirect? Redirect = null)
{
    internal bool IsUnavailableOrRedirect => Code == CacheTransportStatusCode.Unavailable || Redirect != null;

    internal bool IsRouteRefusal => Redirect != null || string.Equals(Detail, ClusterNativeRedirect.RouteUnavailable, StringComparison.Ordinal);

    internal bool IsClockRefusal => Code == CacheTransportStatusCode.Unavailable && string.Equals(Detail, ClusterNativeRedirect.ExpiryNotStarted, StringComparison.Ordinal);

    internal bool IsWindowRefusal => Code == CacheTransportStatusCode.FailedPrecondition && string.Equals(Detail, ClusterNativeRedirect.WindowRefused, StringComparison.Ordinal);
}
