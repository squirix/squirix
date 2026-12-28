using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.ClusterRuntime.Dynamic;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct RangeCatalogGrant(Guid Group, long Available, long Used);
