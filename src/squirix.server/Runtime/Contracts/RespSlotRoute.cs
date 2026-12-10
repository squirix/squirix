using System;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>The routing result before any cache effect or forwarding.</summary>
/// <param name="Kind">Whether to execute, retry, or redirect.</param>
/// <param name="Slot">The requested Redis hash slot.</param>
/// <param name="LocalGroup">The only group the command may execute on.</param>
/// <param name="Address">The advertised endpoint for an ASK or MOVED reply.</param>
internal readonly record struct RespSlotRoute(RespSlotRouteKind Kind, int Slot, string? LocalGroup = null, Uri? Address = null);
