using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Utils;

namespace Squirix.Server;

/// <summary>Loads and maps canonical Squirix server node configuration for hosting entry points.</summary>
public static class Configurator
{
    private static readonly JsonDocumentOptions JsonOptions = new() { AllowTrailingCommas = true, CommentHandling = JsonCommentHandling.Skip };

    static Configurator()
    {
        // Layering seam (ND1400): ServerSerializerMetadata lives in low-level Squirix.Server.Core
        // and must not reference hosting-layer contexts, so the hosting layer seeds the metadata
        // chain here. Runs before any Configurator member; unit tests seed via module initializer.
        ServerSerializerMetadata.RegisterContext(SquirixServerHostingJsonContext.Default);
    }

    private enum MissingCluster
    {
        Reject = 0,
        UseDefaults = 1,
        UseEphemeralDefaults = 2,
    }

    /// <summary>Applies eviction flags over the settings loaded for this node.</summary>
    /// <param name="options">Server options to update.</param>
    /// <param name="mode">Optional disabled, keyCount or memory mode.</param>
    /// <param name="maxKeys">Optional positive limit for keyCount mode.</param>
    /// <exception cref="ArgumentOutOfRangeException">The key limit is zero or negative.</exception>
    /// <exception cref="InvalidOperationException">The mode is unknown or incompatible with the effective limit.</exception>
    public static void ApplyCacheEvictionOverrides(SquirixServerOptions options, string? mode, int? maxKeys)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (mode == null && maxKeys == null)
            return;
        if (maxKeys <= 0)
            throw new ArgumentOutOfRangeException(nameof(maxKeys), "The --max-keys limit must be positive.");

        var previousLimit = options.Eviction?.Capacity;
        if (mode == null && previousLimit == null)
            throw new InvalidOperationException("--max-keys requires keyCount mode. Set --cache-eviction keyCount.");
        mode ??= "keyCount";
        if (string.Equals(mode, "keyCount", StringComparison.Ordinal))
            maxKeys ??= previousLimit;
        options.Eviction = EvictionSettings.Resolve(mode, maxKeys);
    }

    /// <summary>Applies command-line overrides used by the standalone server host.</summary>
    /// <param name="options">Server options to update.</param>
    /// <param name="uri">Optional listen URI override.</param>
    /// <param name="dataDirectory">Optional data directory override.</param>
    /// <param name="persist">When <see langword="true" />, enables journal/snapshot persistence.</param>
    /// <param name="enableReplication">When <see langword="true" />, opts into RF&gt;1 replication.</param>
    public static void ApplyCommandLineOverrides(SquirixServerOptions options, Uri? uri, string? dataDirectory, bool persist = false, bool enableReplication = false)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (uri != null)
            options.Uri = uri;
        if (persist)
            options.UsePersistence();
        if (enableReplication)
            options.ReplicationEnabled = true;
        if (dataDirectory != null)
            options.DataDirectory = FilePathValidator.ResolveValidatedDirectoryPath(dataDirectory);

        ApplyRuntimeDefaults(options);
        AlignLocalPeerWithNodeUrl(options);
        options.Validate();
    }

    /// <summary>Applies runtime defaults after file or callback configuration.</summary>
    /// <param name="options">Server options to update.</param>
    public static void ApplyRuntimeDefaults(SquirixServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.DataDirectory != null)
            options.DataDirectory = FilePathValidator.ResolveValidatedDirectoryPath(options.DataDirectory);
    }

    /// <summary>Copies validated options into a target instance.</summary>
    /// <param name="source">Source options.</param>
    /// <param name="target">Target options.</param>
    public static void CopyOptions(SquirixServerOptions source, SquirixServerOptions target)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(target);

        target.SettingsFilePath = source.SettingsFilePath;
        target.Eviction = source.Eviction;
        target.ExpirationSweepIntervalMilliseconds = source.ExpirationSweepIntervalMilliseconds;
        target.Resp = source.Resp;
        target.ClusterId = source.ClusterId;
        target.LegacyRingKeysPresent = source.LegacyRingKeysPresent;
        target.RebalanceConcurrency = source.RebalanceConcurrency;
        target.RebalanceDiagnosticSlot = source.RebalanceDiagnosticSlot;
        target.GenesisManifestPath = source.GenesisManifestPath;
        target.Join = source.Join?.Snapshot();
        target.MetadataReplacement = source.MetadataReplacement?.Snapshot();
        target.NodeId = source.NodeId;
        target.Uri = source.Uri;
        target.VirtualNodes = source.VirtualNodes;
        target.ReplicaCount = source.ReplicaCount;
        target.ConfigurationGeneration = source.ConfigurationGeneration;
        target.AutomaticFailoverEnabled = source.AutomaticFailoverEnabled;
        target.QuorumReadsEnabled = source.QuorumReadsEnabled;
        target.WaitForRecovery = source.WaitForRecovery;
        target.PersistenceEnabled = source.PersistenceEnabled;
        target.ReplicationEnabled = source.ReplicationEnabled;
        target.MemoryAccountingEnabled = source.MemoryAccountingEnabled;
        target.MetricsEnabled = source.MetricsEnabled;
        target.PrometheusMetricsEnabled = source.PrometheusMetricsEnabled;
        target.PrometheusMetricsPath = source.PrometheusMetricsPath;
        target.DataDirectory = source.DataDirectory;
        target.ForwardConnectTimeout = source.ForwardConnectTimeout;
        CopyBackpressureOptions(source, target);
        ArgumentNullException.ThrowIfNull(source.Journal);
        target.Journal = new SquirixServerJournalOptions
        {
            GroupCommitMaxBatch = source.Journal.GroupCommitMaxBatch,
            GroupCommitMaxWait = source.Journal.GroupCommitMaxWait,
        };
        target.Peers = SquirixServerPeerOptions.Copy(source.Peers);
    }

    /// <summary>Creates hosting options from an optional settings file and configuration callback.</summary>
    /// <param name="configure">Optional callback applied after the settings file baseline.</param>
    /// <param name="settingsPath">Optional explicit settings path.</param>
    /// <param name="loadDiscoveredSettings">When <see langword="true" />, loads a discovered settings file before the callback.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Validated server options.</returns>
    public static async Task<SquirixServerOptions> CreateHostingOptionsAsync(
        Action<SquirixServerOptions>? configure = null,
        string? settingsPath = null,
        bool loadDiscoveredSettings = true,
        CancellationToken cancellationToken = default)
    {
        SquirixServerOptions options;
        if (loadDiscoveredSettings)
        {
            var path = ResolveSettingsPath(settingsPath);
            var missingCluster = settingsPath == null ? MissingCluster.UseDefaults : MissingCluster.Reject;
            options = await LoadHostingSettingsAsync(path, missingCluster, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            options = new SquirixServerOptions();
        }

        configure?.Invoke(options);
        ApplyRuntimeDefaults(options);
        options.Validate();
        if (options.Eviction?.EvictOnMemoryPressure != true)
            return options;
        var raw = await PressureBootstrap.LoadAsync(cancellationToken, options.SettingsFilePath).ConfigureAwait(false);
        PressureBootstrap.ValidateEviction(options.Eviction, options.MemoryAccountingEnabled ?? raw.MemoryAccountingEnabled);
        return options;
    }

    /// <summary>Returns <see langword="true" /> when the host portion of <paramref name="uri" /> can accept a new TCP listener.</summary>
    /// <param name="uri">The node URI to probe.</param>
    /// <returns><see langword="true" /> when the port appears available on loopback.</returns>
    public static bool IsListenPortAvailable(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);

        if (!uri.IsAbsoluteUri || uri.Port <= 0)
            return false;

        using var listener = new TcpListener(IPAddress.Loopback, uri.Port);
        try
        {
            listener.Start();
            return true;
        }
        catch (SocketException)
        {
            return false;
        }
        finally
        {
            try
            {
                listener.Stop();
            }
            catch (Exception exception) when (exception is ObjectDisposedException or SocketException)
            {
                // Best-effort probe cleanup: the listener is disposed right after and a failed release changes nothing.
            }
        }
    }

    /// <summary>Loads <c language="csharp">Squirix:Cluster</c> from a settings file and validates the result.</summary>
    /// <param name="settingsFilePath">Path to the settings JSON file.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The validated server options.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the file is missing, invalid, or fails validation.</exception>
    public static Task<SquirixServerOptions> LoadAsync(string settingsFilePath, CancellationToken cancellationToken = default) =>
        LoadHostingSettingsAsync(settingsFilePath, MissingCluster.Reject, cancellationToken);

    /// <summary>Loads settings from the discovered settings file or, when no settings file exists, creates ephemeral local defaults.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Validated server options.</returns>
    /// <exception cref="InvalidOperationException">Thrown when a settings file exists but cannot be loaded or fails validation.</exception>
    public static Task<SquirixServerOptions> LoadOrCreateDefaultAsync(CancellationToken cancellationToken = default) =>
        LoadOrCreateDefaultAsync(ResolveSettingsPath(), cancellationToken);

    /// <summary>Resolves the data directory hosting uses for <paramref name="options" /> when persistence is enabled.</summary>
    /// <param name="options">Server options carrying the optional data directory and the cluster and node identifiers.</param>
    /// <returns>
    /// The validated <see cref="SquirixServerOptions.DataDirectory" /> when set; otherwise the default
    /// <c language="csharp">SQUIRIX_TEST_ROOT/&lt;cluster&gt;/&lt;node&gt;</c> when that variable is set, else
    /// <c language="csharp">LocalApplicationData/squirix/&lt;cluster&gt;/&lt;node&gt;</c>.
    /// </returns>
    /// <exception cref="ArgumentException">Thrown when the configured data directory or an identifier is not a safe path.</exception>
    /// <exception cref="InvalidOperationException">Thrown when no data directory is set and LocalApplicationData is not available.</exception>
    public static string ResolveEffectiveDataDirectory(SquirixServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        return string.IsNullOrWhiteSpace(options.DataDirectory)
            ? DefaultDataDirectory.Resolve(options.ClusterId, options.NodeId)
            : FilePathValidator.ResolveValidatedDirectoryPath(options.DataDirectory);
    }

    /// <summary>Resolves a settings file path from an explicit path or the standard discovery order.</summary>
    /// <param name="explicitPath">Optional explicit settings path.</param>
    /// <returns>The resolved path when found; otherwise <see langword="null" />.</returns>
    public static string? ResolveSettingsPath(string? explicitPath = null) => explicitPath == null ? SettingsJson.FindSettingsPath() : ResolveValidatedFilePath(explicitPath);

    /// <summary>Validates and canonicalizes an operator-supplied file path.</summary>
    /// <param name="path">Absolute or relative file path.</param>
    /// <returns>Normalized absolute file path.</returns>
    /// <exception cref="ArgumentException">Thrown when the path is empty, contains invalid characters, or has <c language="csharp">.</c> / <c language="csharp">..</c> segments.</exception>
    public static string ResolveValidatedFilePath(string path) => FilePathValidator.ResolveValidatedFilePath(path);

    /// <summary>Attempts to load <c language="csharp">Squirix:Cluster</c> from a settings file.</summary>
    /// <param name="path">Path to the settings JSON file.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// A tuple where <c language="csharp">Success</c> is <see langword="true" /> when loading and validation succeed,
    /// <c language="csharp">Options</c> holds the validated options, and <c language="csharp">Error</c> holds failure text when applicable.
    /// </returns>
    public static Task<(bool Success, SquirixServerOptions? Options, string? Error)> LoadFromFileAsync(string path, CancellationToken cancellationToken = default) =>
        LoadFromFileAsync(path, MissingCluster.Reject, false, cancellationToken);

    /// <summary>Validates cluster and, when <paramref name="strict" /> is <see langword="true" />, optional settings sections.</summary>
    /// <param name="settingsFilePath">Path to the settings JSON file.</param>
    /// <param name="strict">When <see langword="true" />, also validates <c language="csharp">MemoryPressure</c>, <c language="csharp">Snapshot</c>, and <c language="csharp">PrometheusMetrics</c> sections.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// A tuple where <c language="csharp">Success</c> is <see langword="true" /> when validation succeeds and <c language="csharp">Error</c> holds failure text when applicable.
    /// </returns>
    public static async Task<(bool Success, string? Error)> ValidateSettingsFileAsync(string settingsFilePath, bool strict, CancellationToken cancellationToken = default)
    {
        var (success, options, error) = await LoadFromFileAsync(settingsFilePath, cancellationToken).ConfigureAwait(false);
        if (!success)
            return (false, error);
        if (options!.LegacyStartupFailure is { } failure)
            return (false, failure);

        if (!strict)
            return (true, null);

        var failures = new List<string>();
        await UnifiedSettings.ValidateOptionalSectionsAsync(settingsFilePath, failures, cancellationToken).ConfigureAwait(false);

        return failures.Count == 0 ? (true, null) : (false, string.Join(Environment.NewLine, failures));
    }

    /// <summary>Loads settings from <paramref name="discoveredPath" /> or, when it is <see langword="null" />, creates ephemeral local defaults.</summary>
    /// <param name="discoveredPath">The discovered settings file path, or <see langword="null" /> when none exists.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Validated server options.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the settings file cannot be loaded or fails validation.</exception>
    internal static Task<SquirixServerOptions> LoadOrCreateDefaultAsync(string? discoveredPath, CancellationToken cancellationToken) =>
        LoadHostingSettingsAsync(discoveredPath, MissingCluster.UseEphemeralDefaults, cancellationToken);

    /// <summary>Maps validated server options to internal cluster configuration.</summary>
    /// <param name="options">Validated server options.</param>
    /// <returns>Cluster configuration for the node host pipeline.</returns>
    internal static TopologyOptions ToClusterConfig(SquirixServerOptions options)
    {
        options.Validate();
        return SquirixServerOptions.BuildTopology(options);
    }

    private static void CopyBackpressureOptions(SquirixServerOptions source, SquirixServerOptions target)
    {
        ArgumentNullException.ThrowIfNull(source.Backpressure);
        target.Backpressure = new SquirixServerBackpressureOptions
        {
            MaxInFlight = source.Backpressure.MaxInFlight,
            MaxQueue = source.Backpressure.MaxQueue,
            MaxQueueWait = source.Backpressure.MaxQueueWait,
            MaxSlowdownDelay = source.Backpressure.MaxSlowdownDelay,
            NodeRateLimitBurst = source.Backpressure.NodeRateLimitBurst,
            NodeRateLimitPerSecond = source.Backpressure.NodeRateLimitPerSecond,
            PerClientMaxInFlight = source.Backpressure.PerClientMaxInFlight,
            PerClientRateLimitBurst = source.Backpressure.PerClientRateLimitBurst,
            PerClientRateLimitPerSecond = source.Backpressure.PerClientRateLimitPerSecond,
            SlowdownThreshold = source.Backpressure.SlowdownThreshold,
        };
    }

    private static async Task<(bool Success, SquirixServerOptions? Options, string? Error)> LoadFromFileAsync(
        string path,
        MissingCluster missingCluster,
        bool applyRespEnvironment,
        CancellationToken cancellationToken)
    {
        string validatedPath;
        try
        {
            validatedPath = FilePathValidator.ResolveValidatedFilePath(path);
        }
        catch (ArgumentException ex)
        {
            return (false, null, ex.Message);
        }

        if (!File.Exists(validatedPath))
            return (false, null, $"Settings file does not exist: {validatedPath}");

        try
        {
            var bytes = await File.ReadAllBytesAsync(validatedPath, cancellationToken).ConfigureAwait(false);
            using var document = JsonDocument.Parse(bytes, JsonOptions);
            var root = document.RootElement;
            var squirix = root.TryGetProperty("Squirix", out var section) ? section : root;
            var hasCluster = squirix.TryGetProperty("Cluster", out var cluster);
            if (!hasCluster && missingCluster == MissingCluster.Reject)
                return (false, null, "Settings file must define Squirix.Cluster.");

            var options = hasCluster
                ? ThrowHelper.Required(cluster.Deserialize(SquirixServerHostingJsonContext.Default.SquirixServerOptions), "Cannot deserialize Squirix.Cluster.")
                : CreateDefaultOptions(missingCluster);
            options.SettingsFilePath = validatedPath;
            options.LegacyRingKeysPresent = hasCluster && SquirixServerOptions.ContainsLegacyRingKeys(cluster);
            options.Eviction = EvictionSettings.Read(squirix);
            if (squirix.TryGetProperty("Resp", out var resp))
                options.Resp = ThrowHelper.Required(resp.Deserialize(SquirixServerHostingJsonContext.Default.RespFileSettings), "Cannot deserialize Squirix.Resp.").ToOptions();

            if (applyRespEnvironment)
                options.Resp = RespSettings.ApplyEnvironment(options.Resp);

            ApplyRuntimeDefaults(options);
            return options.TryValidate(out var failures) ? (true, options, null) : (false, null, string.Join(Environment.NewLine, failures));
        }
        catch (ArgumentException ex)
        {
            return (false, null, ex.Message);
        }
        catch (JsonException ex)
        {
            return (false, null, ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return (false, null, ex.Message);
        }
    }

    private static async Task<SquirixServerOptions> LoadHostingSettingsAsync(string? path, MissingCluster missingCluster, CancellationToken cancellationToken)
    {
        if (path == null)
        {
            var defaults = CreateDefaultOptions(missingCluster);
            defaults.Resp = RespSettings.ApplyEnvironment(defaults.Resp);
            return defaults;
        }

        var (success, loaded, error) = await LoadFromFileAsync(path, missingCluster, true, cancellationToken).ConfigureAwait(false);
        if (!success)
            throw new InvalidOperationException(error);

        var options = ThrowHelper.Required(loaded, "Settings file did not produce server options.");
        var (_, metrics) = await PrometheusMetricsBootstrap.MergeFromSettingsFilePathAsync(path, new PrometheusMetricsEndpointOptions(), cancellationToken).ConfigureAwait(false);
        options.PrometheusMetricsEnabled = metrics.Enabled;
        options.PrometheusMetricsPath = metrics.Path;
        return options;
    }

    /// <summary>Aligns the local peer URI with the node URI after command-line overrides.</summary>
    /// <param name="options">Server options to update.</param>
    private static void AlignLocalPeerWithNodeUrl(SquirixServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        for (var i = 0; i < options.Peers.Count; i++)
        {
            var peer = options.Peers[i];
            if (!string.Equals(peer.NodeId, options.NodeId, StringComparison.Ordinal))
                continue;

            if (!string.Equals(peer.Uri.AbsoluteUri, options.Uri.AbsoluteUri, StringComparison.OrdinalIgnoreCase))
                peer.Uri = options.Uri;

            return;
        }
    }

    private static SquirixServerOptions CreateDefaultOptions(MissingCluster missingCluster)
    {
        if (missingCluster != MissingCluster.UseEphemeralDefaults)
            return new SquirixServerOptions();

        using var listener = new TcpListener(IPAddress.Loopback, 0);
        try
        {
            listener.Start();
            return listener.LocalEndpoint is IPEndPoint endpoint
                ? new SquirixServerOptions { Uri = new Uri(InvariantDigitStrings.FormatTcpOrigin("localhost", endpoint.Port)) }
                : throw new InvalidOperationException("TcpListener did not expose a local IPEndPoint.");
        }
        finally
        {
            try
            {
                listener.Stop();
            }
            catch (Exception exception) when (exception is ObjectDisposedException or SocketException)
            {
                // Best-effort probe cleanup: the listener is disposed right after and a failed release changes nothing.
            }
        }
    }

    private static class RespSettings
    {
        internal static RespOptions ApplyEnvironment(RespOptions configured)
        {
            var rawEnabled = EnvVariables.ReadString("SQUIRIX_RESP_ENABLED");
            var enabled = rawEnabled == null ? configured.Enabled : ParseEnabled(rawEnabled);
            return new RespOptions
            {
                Enabled = enabled,
                BindAddress = enabled ? EnvVariables.ReadString("SQUIRIX_RESP_BIND_ADDRESS") ?? configured.BindAddress : configured.BindAddress,
                Port = enabled ? EnvVariables.ReadInt("SQUIRIX_RESP_PORT") ?? configured.Port : configured.Port,
            };
        }

        private static bool ParseEnabled(string value) => value switch
        {
            "1" => true,
            "0" => false,
            _ => bool.TryParse(value, out var enabled) ? enabled : throw new InvalidOperationException("SQUIRIX_RESP_ENABLED must be true or false."),
        };
    }
}
