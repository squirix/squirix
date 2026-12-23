using System;

namespace Squirix.Server.Cluster.Dynamic;

[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeCatalogGrant(Guid Group, long Available, long Used);
