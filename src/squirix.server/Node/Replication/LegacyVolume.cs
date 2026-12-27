using System;
using System.IO;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Node.Replication;

/// <summary>Recognizes pre-catalog storage without interpreting the legacy topology format.</summary>
internal static class LegacyVolume
{
    internal const string StampFileName = "topology.stamp";
    internal const string StampTempFileName = StampFileName + FileExtensions.Temp;

    internal static bool HasDurableCacheJournalState(string dataDirectory) => JournalReader.HasSegments(dataDirectory);

    internal static bool HasStamp(string dataDirectory)
    {
        try
        {
            _ = File.GetAttributes(Path.Join(dataDirectory, StampFileName));
            return true;
        }
        catch (Exception error) when (error is FileNotFoundException or DirectoryNotFoundException)
        {
            return false;
        }
    }
}
