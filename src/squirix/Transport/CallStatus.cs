using System;
using Squirix.Networking.Scurry;

namespace Squirix.Transport;

internal readonly record struct CallStatus(CacheTransportStatusCode Code, string Detail, Exception? Cause = null, bool PayloadTooLarge = false, ClusterNativeRedirect? Redirect = null);
