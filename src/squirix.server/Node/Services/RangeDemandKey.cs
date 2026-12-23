namespace Squirix.Server.Node.Services;

/// <summary>Space-Saving upper bound. Count minus Error is guaranteed demand for this hash.</summary>
/// <param name="Hash">Observed routing hash.</param>
/// <param name="Count">Upper estimate of the access count.</param>
/// <param name="Error">Maximum overestimate of the access count.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeDemandKey(ulong Hash, long Count, long Error);
