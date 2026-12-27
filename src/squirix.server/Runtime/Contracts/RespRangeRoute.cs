using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

internal readonly record struct RespRangeRoute(string? Destination, ClusterDirectHint Hint);
