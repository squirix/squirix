using System;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Internal.Cluster.Transport;

/// <summary>The native endpoint and routing coordinates for one point operation.</summary>
/// <param name="Address">The elected leader native endpoint.</param>
/// <param name="Hint">The group, epoch, term and temporary import flag.</param>
internal readonly record struct NativeClusterRoute(Uri Address, ClusterDirectHint Hint);
