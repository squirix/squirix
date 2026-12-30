using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Prepares the verified WAL prefix before writer startup.</summary>
internal static class JournalCoordinatorFactory
{
    internal static WalRecovery PrepareHosted(PersistenceOptions options, State manifest, List<JournalRepair> repairs, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        _ = System.IO.Directory.CreateDirectory(options.DataDir);
        DeleteOrphanedRollTempFiles(options.DataDir);
        return WalRecovery.Prepare(options.DataDir, manifest, repairs, token);
    }

    /// <summary>
    /// Deletes orphaned roll-target temp files left by a crash between header staging and atomic publication.
    /// Best-effort: temp files are invisible to segment enumeration and are truncated on reuse, so a cleanup
    /// failure must not fail startup.
    /// </summary>
    /// <param name="dataDir">Persistence directory containing journal segment files.</param>
    private static void DeleteOrphanedRollTempFiles(string dataDir)
    {
        string[] files;
        try
        {
            if (!Directory.Exists(dataDir))
                return;

            files = Directory.GetFiles(dataDir, $"{FilePrefixes.Journal}*.tmp", SearchOption.TopDirectoryOnly);
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return;
        }

        foreach (var file in files)
            _ = FileEx.TryDeleteFile(file);
    }
}
