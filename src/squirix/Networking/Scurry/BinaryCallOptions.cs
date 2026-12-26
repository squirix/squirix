using System;
using System.Threading;

namespace Squirix.Networking.Scurry;

internal readonly record struct BinaryCallOptions(
    DateTime Deadline,
    CancellationToken CancellationToken,
    CancellationToken CallerToken,
    long Expires = 0,
    ClusterDirectHint? Direct = null);
