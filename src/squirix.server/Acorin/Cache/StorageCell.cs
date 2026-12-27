using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.Acorin.Cache;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct StorageCell(ulong Hash, Guid Group, long Resident, long Backed);
