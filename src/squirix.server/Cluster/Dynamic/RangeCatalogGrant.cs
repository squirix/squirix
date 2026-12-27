using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.Cluster.Dynamic;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeCatalogGrant(Guid Group, long Available, long Used);
