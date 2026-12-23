using System;

namespace Squirix.Server.Host;

internal sealed record ReplicaReplacement(Guid OperationId, Guid GroupId, string ReplacedNodeId);
