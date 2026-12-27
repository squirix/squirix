namespace Squirix.ProtocolModel;

/// <summary>The fields observed for one resident key.</summary>
/// <param name="Hash">The unsigned partition hash.</param>
/// <param name="Namespace">The cache namespace.</param>
/// <param name="Key">The user key.</param>
/// <param name="Value">The integer test value.</param>
/// <param name="Version">The version stored with the value.</param>
/// <param name="Deadline">The absolute expiry ticks, or zero.</param>
public sealed record RangeInventoryTraceEntry(ulong Hash, string Namespace, string Key, long Value, long Version, long Deadline);
