using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

internal sealed record RangeTransferManifest(
    RangeTransferIdentity Identity, HandoffLogPosition Freeze, long Length, int Count, string Digest);
