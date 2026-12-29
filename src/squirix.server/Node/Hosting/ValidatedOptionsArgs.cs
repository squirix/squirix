using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Storage;

namespace Squirix.Server.Node.Hosting;

/// <summary>Option overrides for <see cref="NodeOptionsRegistration.AddSquirixValidatedOptionsAsync" />.</summary>
[Immutable]
internal sealed class ValidatedOptionsArgs
{
    internal AdmissionOptions? BackpressureOptions { get; init; }

    internal required MtlsCertificate Certificate { get; init; }

    internal required PressureOptions MemoryPressureOptions { get; init; }

    internal required MtlsOptions MtlsOptions { get; init; }

    internal PersistenceOptions? PersistenceOptions { get; init; }

    internal PrometheusMetricsEndpointOptions? PrometheusMetricsOptions { get; init; }

    internal string? SettingsFilePath { get; init; }
}
