namespace Squirix.Server.Node.Services;

/// <summary>Inclusive observed bounds and unweighted client demand. PeakBytes is the largest individual sample.</summary>
/// <param name="Hash">First observed hash.</param>
/// <param name="Last">Last observed hash.</param>
/// <param name="Reads">Read count.</param>
/// <param name="Writes">Write count.</param>
/// <param name="Bytes">Total observed bytes.</param>
/// <param name="PeakBytes">Largest observed value in bytes.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeLoadBin(ulong Hash, ulong Last, long Reads, long Writes, long Bytes, long PeakBytes);
