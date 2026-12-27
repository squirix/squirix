using System.Runtime.InteropServices;

namespace Squirix.Server.Acorin.Cache;

[StructLayout(LayoutKind.Auto)]
internal readonly record struct StoragePage(int Pages, int Count, int Next);
