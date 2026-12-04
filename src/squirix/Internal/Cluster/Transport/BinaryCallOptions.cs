using System;
using System.Threading;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Internal.Cluster.Transport;

internal readonly record struct BinaryCallOptions(DateTime Deadline, CancellationToken CancellationToken, CancellationToken CallerToken, long Expires = 0, ClusterDirectHint? Direct = null);
