using System;
using System.Collections.Generic;
using Squirix.Server.Attributes;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Storage;
using Squirix.Server.TestKit.Hosting;

namespace Squirix.Testing.ServerHosting.Support;

/// <summary>Optional knobs for <see cref="NodeIntegrationTestBase" /> node startup.</summary>
[Immutable]
internal sealed class IntegrationStartOptions : ClusterStartOptions
{
    internal AdmissionOptions? BackpressureOptions { get; init; }

    internal bool CleanTestDir { get; init; } = true;

    internal TimeSpan? ExpirationSweepInterval { get; init; }

    internal string? ExtraScope { get; init; }

    internal bool FoundationOnly { get; init; }

    /// <summary>Gets the memory pressure options of each node by node identifier; a node that is not listed keeps the defaults.</summary>
    internal IReadOnlyDictionary<string, PressureOptions>? MemoryPressureByNode { get; init; }

    /// <summary>
    /// Gets a value indicating whether the node starts without provisioned cluster mTLS: peers carry no internode
    /// URLs and the host receives empty <see cref="Squirix.Server.ClusterRuntime.MtlsOptions" /> instead of test-generated
    /// material. Only for negative tests of the RF&gt;1 mTLS activation guard.
    /// </summary>
    internal bool OmitClusterMtls { get; init; }

    internal PersistenceOptions? PersistenceOptions { get; init; }

    internal bool UsePersistence { get; init; }

    internal bool WaitForRecovery { get; init; } = true;
}
