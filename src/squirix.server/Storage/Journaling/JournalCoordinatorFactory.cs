using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Prepares the verified WAL prefix before writer startup.</summary>
internal static class JournalCoordinatorFactory
{
    internal static WalRecovery PrepareHosted(PersistenceOptions options, State manifest, List<JournalRepair> repairs, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        _ = System.IO.Directory.CreateDirectory(options.DataDir);
        JournalRecoveryScan.DeleteOrphanedRollTempFiles(options.DataDir);
        return WalRecovery.Prepare(options.DataDir, manifest, repairs, token);
    }
}
