using System;
using System.Threading;
using Squirix.Server.Storage.Manifest;

namespace Squirix.Server.Storage.Snapshot;

internal interface IIncrementalSnapshotWriter
{
    (string Path, int Count) WriteGeneration(int index, SnapshotRef? basis, int segment, ulong through, DateTime? cutoff, CancellationToken token);
}
