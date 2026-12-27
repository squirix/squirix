using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Networking.Management;

namespace Squirix.Server.Host;

internal static class Program
{
    private static Task<int> Main(string[] args) => SquirixServerProcess.RunAsync(args);

    private static class SquirixServerProcess
    {
        private const string DoctorDataDirectoryUnavailable =
            "Persistence is enabled without a data directory and the default data directory cannot be resolved, so run would refuse to start; see the Persistence line above.";

        private const string DoctorReplicaMismatch =
            "Durable replica state in the data directory does not match the configured topology; see the MISMATCH, UNREADABLE, or MISSING lines above.";

        private const string HelpText = "Squirix.Server.Host\n\n" + "Commands:\n" +
                                        "  run [--expansion-request PATH | --removal-request PATH] [--strict] [--tls] [--persist] [--enable-replication] [--metrics] [--memory-accounting] [--urls URL] [--data-dir PATH] [--settings PATH] [--cache-eviction disabled|keyCount|memory] [--max-keys COUNT] [runtime options]\n" +
                                        "  pair | pair list | pair revoke <id>\n" + "  init [--settings PATH]\n" + "  validate-config --settings PATH [--strict]\n" +
                                        "  doctor [--strict] [--tls] [--persist] [--memory-accounting] [--urls URL] [--data-dir PATH] [--settings PATH] [--cache-eviction disabled|keyCount|memory] [--max-keys COUNT] [runtime options]\n" +
                                        "  version\n" + "  help\n\nRuntime options for run and doctor:\n" + RuntimeOptionsHelp;

        private const string RuntimeOptionsHelp = "  --resp-port PORT                        RESP TCP port (0..65535; 0 allocates a port).\n" +
                                                  "  --expiration-sweep-interval-ms MS       Background TTL sweep interval in milliseconds (-1 disables; otherwise positive).\n" +
                                                  "  --journal-group-commit-max-wait-ms MS   Journal batching wait in whole milliseconds (0..100; 0 adds no delay).\n";

        internal static async Task<int> RunAsync(string[] args)
        {
            try
            {
                if (args.Length > 0 && string.Equals(args[0], "pair", StringComparison.Ordinal))
                    return Pair(args);
                var command = SquirixServerCommand.Parse(args);
                return command.Name switch
                {
                    "run" => await RunServerAsync(command).ConfigureAwait(false),
                    "init" => await InitializeAsync(command).ConfigureAwait(false),
                    "validate-config" => await ValidateConfigAsync(command).ConfigureAwait(false),
                    "doctor" => await DoctorAsync(command).ConfigureAwait(false),
                    "version" => Version(),
                    "help" => Help(),
                    _ => throw new InvalidOperationException($"Unknown command '{command.Name}'. Run 'squirix-server help'."),
                };
            }
            catch (Exception ex) when (ex is InvalidOperationException or PlatformNotSupportedException or IOException or InvalidDataException or UnauthorizedAccessException
                                           or ArgumentException)
            {
                await WriteConsoleLineAsync(Console.Error, $"[Squirix.Server] Error: {ex.Message}").ConfigureAwait(false);
                return 1;
            }
        }

        private static async Task<int> DoctorAsync(SquirixServerCommand command)
        {
            var options = await LoadOptionsAsync(command).ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, "[Squirix.Server] Doctor").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  Runtime: {Environment.Version}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  OS: {Environment.OSVersion}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  Cluster ID: {options.ClusterId}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  Node ID: {options.NodeId}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  URL: {options.Uri}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, options.ReplicationEnabled ? "  Mode: dynamic cluster" : "  Mode: standalone").ConfigureAwait(false);

            await WriteConsoleLineAsync(Console.Out, string.Create(CultureInfo.InvariantCulture, $"  RESP port: {options.Resp.Port}")).ConfigureAwait(false);
            await WriteConsoleLineAsync(
                Console.Out,
                string.Create(CultureInfo.InvariantCulture, $"  Expiration sweep interval (ms): {options.ExpirationSweepIntervalMilliseconds}")).ConfigureAwait(false);
            await WriteConsoleLineAsync(
                Console.Out,
                string.Create(CultureInfo.InvariantCulture, $"  Journal group commit max wait (ms): {options.Journal.GroupCommitMaxWait.TotalMilliseconds}")).ConfigureAwait(false);

            // Reported with the settings it describes, before the data directory checks: a replica mismatch error must not
            // follow a "valid" line that only means the settings loaded.
            await WriteConsoleLineAsync(Console.Out, "  Configuration: valid").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, Configurator.IsListenPortAvailable(options.Uri) ? "  Listen port: available" : "  Listen port: NOT available (already in use)")
               .ConfigureAwait(false);
            var dataDirectory = await WritePersistenceStatusAsync(options).ConfigureAwait(false);

            // Hosting fails startup when it cannot resolve the default data directory, so doctor fails the same way.
            if (options.PersistenceEnabled && dataDirectory == null)
                throw new InvalidOperationException(DoctorDataDirectoryUnavailable);

            if (dataDirectory != null)
                await WriteConsoleLineAsync(Console.Out, "  Data directory access: read-only inspection (write access not tested)").ConfigureAwait(false);

            var replicaMismatch = await WriteReplicaStatusAsync(dataDirectory, options, CancellationToken.None).ConfigureAwait(false);
            return replicaMismatch ? throw new InvalidOperationException(DoctorReplicaMismatch) : 0;
        }

        private static int Help()
        {
            Console.Out.WriteLine(HelpText);
            return 0;
        }

        private static async Task<int> InitializeAsync(SquirixServerCommand command)
        {
            var path = Configurator.ResolveSettingsPath(command.SettingsPath ?? "appsettings.json")!;
            if (File.Exists(path))
                throw new InvalidOperationException($"Settings file already exists: {path}");

            File.Copy(Path.Join(AppContext.BaseDirectory, "appsettings.example.json"), path);
            _ = await LoadSettingsAsync(path, CancellationToken.None).ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"[Squirix.Server] Created settings: {path}").ConfigureAwait(false);
            return 0;
        }

        private static Task<SquirixServerOptions> LoadOptionsAsync(SquirixServerCommand command) => Configurator.CreateHostingOptionsAsync(
            command.ApplyOverrides,
            command.SettingsPath,
            cancellationToken: CancellationToken.None);

        private static Task<SquirixServerOptions> LoadSettingsAsync(string path, CancellationToken cancellationToken = default) => Configurator.LoadAsync(path, cancellationToken);

        private static int Pair(string[] args)
        {
            var store = PairingStore.FromEnvironment() ?? PairingDisabled();
            if (args.Length == 1)
            {
                Console.Out.WriteLine(store.Issue());
            }
            else if (args is [_, "list"])
            {
                foreach (var id in store.List())
                    Console.Out.WriteLine(id);
            }
            else if (args is [_, "revoke", var id])
            {
                return store.Revoke(id) ? 0 : 1;
            }
            else
            {
                throw new InvalidOperationException("Usage: pair | pair list | pair revoke <id>");
            }

            return 0;
        }

        private static PairingStore PairingDisabled() => throw new InvalidOperationException("Pairing is disabled.");

        private static string? ResolveSettingsPath(SquirixServerCommand command) => Configurator.ResolveSettingsPath(command.SettingsPath);

        private static async Task<int> RunServerAsync(SquirixServerCommand command)
        {
            var options = await LoadOptionsAsync(command).ConfigureAwait(false);
            var server = await SquirixServer.StartAsync(options, CancellationToken.None).ConfigureAwait(false);
            await using var lifetime = server.ConfigureAwait(false);
            await WriteRunServerStatusAsync(command, options, server.ManagementUri).ConfigureAwait(false);
            if (server.RespUri is { } resp)
                await WriteConsoleLineAsync(Console.Out, $"[Squirix.Server] RESP: {resp}").ConfigureAwait(false);
            if (command.RemovalPath != null)
                await RemovalRequest.ReconcileAsync(server, command.RemovalPath).ConfigureAwait(false);
            if (command.ExpansionPath != null)
                await ExpansionRequest.ReconcileAsync(server, command.ExpansionPath).ConfigureAwait(false);
            await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, server.ApplicationStopping).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return 0;
        }

        private static async Task<int> ValidateConfigAsync(SquirixServerCommand command)
        {
            if (command.SettingsPath == null)
                throw new InvalidOperationException("validate-config requires --settings PATH.");

            var (success, error) = await Configurator.ValidateSettingsFileAsync(command.SettingsPath, command.Strict, CancellationToken.None).ConfigureAwait(false);
            if (!success)
                throw new InvalidOperationException(error);

            var scope = command.Strict ? "full settings" : "cluster settings";
            await WriteConsoleLineAsync(Console.Out, $"[Squirix.Server] {scope} valid: {Path.GetFullPath(command.SettingsPath)}").ConfigureAwait(false);
            return 0;
        }

        private static int Version()
        {
            Console.Out.WriteLine(BuildMetadata.InformationalVersion);
            return 0;
        }

        private static Task WriteConsoleLineAsync(TextWriter writer, string? line = null) => writer.WriteLineAsync(line.AsMemory(), CancellationToken.None);

        /// <summary>Reports the effective persistence directory without creating or changing any files.</summary>
        /// <param name="options">The loaded server options.</param>
        /// <returns>
        /// The inspected data directory; <see langword="null" /> when persistence is disabled, or when no data directory is set and
        /// the default one cannot be resolved.
        /// </returns>
        private static async Task<string?> WritePersistenceStatusAsync(SquirixServerOptions options)
        {
            if (!options.PersistenceEnabled)
            {
                await WriteConsoleLineAsync(Console.Out, "  Persistence: disabled").ConfigureAwait(false);
                return null;
            }

            string dataDirectory;
            try
            {
                dataDirectory = Configurator.ResolveEffectiveDataDirectory(options);
            }
            catch (InvalidOperationException ex)
            {
                await WriteConsoleLineAsync(Console.Out, $"  Persistence: enabled (data dir: unavailable; {ex.Message})").ConfigureAwait(false);
                return null;
            }

            var source = string.IsNullOrWhiteSpace(options.DataDirectory) ? ", default" : string.Empty;
            await WriteConsoleLineAsync(Console.Out, $"  Persistence: enabled (data dir: {dataDirectory}{source})").ConfigureAwait(false);
            return dataDirectory;
        }

        /// <summary>Writes the offline replica report lines for the doctor command.</summary>
        /// <param name="dataDirectory">The data directory hosting uses, or <see langword="null" /> when persistence is disabled.</param>
        /// <param name="options">The loaded server options.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true" /> when the report found durable replica state that disagrees with the configured topology.</returns>
        private static async Task<bool> WriteReplicaStatusAsync(string? dataDirectory, SquirixServerOptions options, CancellationToken cancellationToken)
        {
            if (dataDirectory == null)
            {
                await WriteConsoleLineAsync(Console.Out, "  Replication: not activated (persistence disabled)").ConfigureAwait(false);
                return false;
            }

            var report = await ReplicaDoctor.BuildReportAsync(options, dataDirectory, cancellationToken).ConfigureAwait(false);
            for (var i = 0; i < report.Lines.Count; i++)
                await WriteConsoleLineAsync(Console.Out, "  " + report.Lines[i]).ConfigureAwait(false);

            return report.HasMismatch;
        }

        private static async Task WriteRunServerStatusAsync(SquirixServerCommand command, SquirixServerOptions options, Uri management)
        {
            await WriteConsoleLineAsync(Console.Out, "[Squirix.Server] Server is ready.").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  URL: {options.Uri}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  Health endpoint: {new Uri(management, "/health")}").ConfigureAwait(false);
            if (options is { MetricsEnabled: true, PrometheusMetricsEnabled: true })
                await WriteConsoleLineAsync(Console.Out, $"  Metrics endpoint: {new Uri(management, options.PrometheusMetricsPath)}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  Node ID: {options.NodeId}").ConfigureAwait(false);
            _ = await WritePersistenceStatusAsync(options).ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"  Settings: {ResolveSettingsPath(command) ?? "<defaults>"}").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out).ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, "Client:").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, $"await using var client = await SquirixClient.ConnectAsync(new Uri(\"{options.Uri}\"));").ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out).ConfigureAwait(false);
            await WriteConsoleLineAsync(Console.Out, "Waiting for shutdown (Ctrl+C)...").ConfigureAwait(false);
        }

        /// <summary>Parsed CLI command and option flags for the standalone server host.</summary>
        /// <param name="Name">Command name such as <c language="csharp">run</c>, <c language="csharp">init</c>, or <c language="csharp">help</c>.</param>
        /// <param name="Strict">Whether strict configuration validation is requested.</param>
        /// <param name="Uri">Optional listen URI override from <c language="csharp">--urls</c>.</param>
        /// <param name="DataDirectory">Optional data directory override from <c language="csharp">--data-dir</c>.</param>
        /// <param name="Persist">Whether persistence was requested via <c language="csharp">--persist</c>.</param>
        /// <param name="EnableReplication">Whether replication was requested via <c language="csharp">--enable-replication</c>.</param>
        /// <param name="EnableMetrics">Whether server metrics collection was requested via <c language="csharp">--metrics</c>.</param>
        /// <param name="SettingsPath">Optional settings file path from <c language="csharp">--settings</c>.</param>
        [Immutable]
        private sealed record SquirixServerCommand(
            string Name,
            bool Strict,
            Uri? Uri,
            string? DataDirectory,
            bool Persist,
            bool EnableReplication,
            bool EnableMetrics,
            string? SettingsPath)
        {
            internal string? ExpansionPath { get; init; }

            internal string? RemovalPath { get; init; }

            private string? EvictionMode { get; init; }

            private int? ExpirationSweepInterval { get; init; }

            private int? JournalGroupCommitMaxWait { get; init; }

            private int? MaxKeys { get; init; }

            private bool MemoryAccountingEnabled { get; init; }

            private int? RespPort { get; init; }

            private bool Tls { get; init; }

            internal static SquirixServerCommand Parse(string[] args)
            {
                var name = ResolveName(args);
                return ApplyFlags(args, ResolveFlagStart(args, name), name);
            }

            internal void ApplyOverrides(SquirixServerOptions options)
            {
                if (EnableMetrics)
                    options.MetricsEnabled = true;
                if (MemoryAccountingEnabled)
                    options.MemoryAccountingEnabled = true;

                if (RespPort is { } port)
                    options.Resp = new RespOptions { Enabled = options.Resp.Enabled, BindAddress = options.Resp.BindAddress, Port = port };
                if (ExpirationSweepInterval is { } interval)
                    options.ExpirationSweepIntervalMilliseconds = interval;
                if (JournalGroupCommitMaxWait is { } wait)
                    options.Journal.GroupCommitMaxWait = TimeSpan.FromMilliseconds(wait);

                Configurator.ApplyCacheEvictionOverrides(options, EvictionMode, MaxKeys);
                var endpoint = Uri ?? options.Uri;
                if (Tls && string.Equals(endpoint.Scheme, "tcp", StringComparison.Ordinal))
                    endpoint = new UriBuilder(endpoint) { Scheme = Uri.UriSchemeHttps }.Uri;
                Configurator.ApplyCommandLineOverrides(options, endpoint, DataDirectory, Persist, EnableReplication);
            }

            private static SquirixServerCommand ApplyFlags(string[] args, int start, string name)
            {
                var state = new FlagState();
                for (var i = start; i < args.Length; i++)
                {
                    if (!TryApplyFlag(args, state, ref i))
                        return HelpCommand();
                }

                ValidateCommandFlags(name, state);

                return new SquirixServerCommand(name, state.Strict, state.Uri, state.DataDirectory, state.Persist, state.EnableReplication, state.EnableMetrics, state.SettingsPath)
                {
                    ExpansionPath = state.ExpansionPath,
                    RemovalPath = state.RemovalPath,
                    Tls = state.Tls,
                    EvictionMode = state.EvictionMode,
                    MaxKeys = state.MaxKeys,
                    RespPort = state.RespPort,
                    ExpirationSweepInterval = state.ExpirationSweepInterval,
                    JournalGroupCommitMaxWait = state.JournalGroupCommitMaxWait,
                    MemoryAccountingEnabled = state.MemoryAccountingEnabled,
                };
            }

            private static SquirixServerCommand HelpCommand() => new("help", false, null, null, false, false, false, null);

            private static bool IsHelpFlag(string flag) => string.Equals(flag, "--help", StringComparison.Ordinal) || string.Equals(flag, "-h", StringComparison.Ordinal);

            private static string ReadFlagValue(string[] args, ref int index)
            {
                index++;
                return index >= args.Length || args[index].StartsWith("--", StringComparison.Ordinal)
                    ? throw new InvalidOperationException($"Argument '{args[index - 1]}' requires a value.")
                    : args[index];
            }

            private static int ReadInteger(string[] args, ref int index)
            {
                var flag = args[index];
                var value = ReadFlagValue(args, ref index);
                return int.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var number)
                    ? number
                    : throw new InvalidOperationException($"Argument '{flag}' requires a 32-bit integer.");
            }

            private static int ReadMaxKeys(string[] args, ref int index)
            {
                var value = ReadFlagValue(args, ref index);
                return int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var count) && count > 0
                    ? count
                    : throw new InvalidOperationException("--max-keys requires a positive 32-bit integer.");
            }

            private static int ResolveFlagStart(string[] args, string name)
            {
                var isImplicitRun = string.Equals(name, "run", StringComparison.OrdinalIgnoreCase) && (args.Length == 0 || args[0].StartsWith("--", StringComparison.Ordinal));
                return isImplicitRun ? 0 : 1;
            }

            private static string ResolveName(string[] args) => args.Length == 0 || args[0].StartsWith("--", StringComparison.Ordinal) ? "run" : args[0];

            private static bool TryApplyFlag(string[] args, FlagState state, ref int index)
            {
                var flag = args[index];
                return IsHelpFlag(flag) switch
                {
                    true => false,
                    false when TryApplySwitchFlag(flag, state) => true,
                    false when TryApplyValueFlag(args, flag, state, ref index) => true,
                    _ => throw new InvalidOperationException($"Unknown argument '{flag}'."),
                };
            }

            private static bool TryApplyHostFlag(string[] args, string flag, FlagState state, ref int index)
            {
                switch (flag)
                {
                    case "--urls":
                        state.SetUri(new Uri(ReadFlagValue(args, ref index), UriKind.Absolute));
                        return true;
                    case "--data-dir":
                        state.SetDataDirectory(ReadFlagValue(args, ref index));
                        return true;
                    case "--removal-request":
                        state.RemovalPath = Path.GetFullPath(ReadFlagValue(args, ref index));
                        return true;
                    case "--expansion-request":
                        state.ExpansionPath = Path.GetFullPath(ReadFlagValue(args, ref index));
                        return true;
                    case "--settings":
                        state.SetSettingsPath(ReadFlagValue(args, ref index));
                        return true;
                    default:
                        return false;
                }
            }

            /// <summary>Applies switches that take no value.</summary>
            /// <param name="flag">The raw command-line argument.</param>
            /// <param name="state">The accumulated flag state.</param>
            /// <returns><see langword="true" /> when the flag was consumed; otherwise <see langword="false" />.</returns>
            private static bool TryApplySwitchFlag(string flag, FlagState state)
            {
                switch (flag)
                {
                    case "--tls":
                        state.Tls = true;
                        return true;
                    case "--strict":
                        state.SetStrict();
                        return true;
                    case "--persist":
                        state.SetPersist();
                        return true;
                    case "--enable-replication":
                        state.SetEnableReplication();
                        return true;
                    case "--metrics":
                        state.SetEnableMetrics();
                        return true;
                    case "--memory-accounting":
                        state.SetMemoryAccountingEnabled();
                        return true;
                    default:
                        return false;
                }
            }

            /// <summary>Applies value flags: <c language="csharp">--urls</c>, <c language="csharp">--data-dir</c>, <c language="csharp">--settings</c>.</summary>
            /// <param name="args">The raw command-line arguments.</param>
            /// <param name="flag">The flag whose value follows.</param>
            /// <param name="state">The accumulated flag state.</param>
            /// <param name="index">The current argument index, advanced past the consumed value.</param>
            /// <returns><see langword="true" /> when the flag was consumed; otherwise <see langword="false" />.</returns>
            /// <exception cref="InvalidOperationException">A value is missing or the key limit is invalid.</exception>
            private static bool TryApplyValueFlag(string[] args, string flag, FlagState state, ref int index)
            {
                switch (flag)
                {
                    case "--cache-eviction":
                        state.EvictionMode = ReadFlagValue(args, ref index);
                        return true;
                    case "--max-keys":
                        state.MaxKeys = ReadMaxKeys(args, ref index);
                        return true;
                    case "--resp-port":
                        state.RespPort = ReadInteger(args, ref index);
                        return true;
                    case "--expiration-sweep-interval-ms":
                        state.ExpirationSweepInterval = ReadInteger(args, ref index);
                        return true;
                    case "--journal-group-commit-max-wait-ms":
                        state.JournalGroupCommitMaxWait = ReadInteger(args, ref index);
                        return true;
                    default:
                        return TryApplyHostFlag(args, flag, state, ref index);
                }
            }

            private static void ValidateCommandFlags(string name, FlagState state)
            {
                if (state.RemovalPath != null && (state.ExpansionPath != null || !string.Equals(name, "run", StringComparison.Ordinal)))
                    throw new InvalidOperationException("--removal-request requires run without --expansion-request.");
                if (state.ExpansionPath != null && !string.Equals(name, "run", StringComparison.Ordinal))
                    throw new InvalidOperationException("--expansion-request applies only to run.");
                if (string.Equals(name, "run", StringComparison.Ordinal) || string.Equals(name, "doctor", StringComparison.Ordinal))
                    return;
                if (state.Tls)
                    throw new InvalidOperationException("--tls applies only to run and doctor.");
                if (state.MemoryAccountingEnabled)
                    throw new InvalidOperationException("--memory-accounting applies only to run and doctor.");

                if (state is { RespPort: not null } or { ExpirationSweepInterval: not null } or { JournalGroupCommitMaxWait: not null })
                    throw new InvalidOperationException("RESP port, expiration sweep and journal wait flags apply only to run and doctor.");

                if (state.EvictionMode != null || state.MaxKeys != null)
                    throw new InvalidOperationException("Cache eviction flags apply only to run and doctor.");
            }

            private sealed class FlagState
            {
                internal string? DataDirectory { get; private set; }

                internal bool EnableMetrics { get; private set; }

                internal bool EnableReplication { get; private set; }

                internal string? EvictionMode { get; set; }

                internal string? ExpansionPath { get; set; }

                internal string? RemovalPath { get; set; }

                internal int? ExpirationSweepInterval { get; set; }

                internal int? JournalGroupCommitMaxWait { get; set; }

                internal int? MaxKeys { get; set; }

                internal bool MemoryAccountingEnabled { get; private set; }

                internal bool Persist { get; private set; }

                internal int? RespPort { get; set; }

                internal string? SettingsPath { get; private set; }

                internal bool Strict { get; private set; }

                internal bool Tls { get; set; }

                internal Uri? Uri { get; private set; }

                internal void SetDataDirectory(string value) => DataDirectory = value;

                internal void SetEnableMetrics() => EnableMetrics = true;

                internal void SetEnableReplication() => EnableReplication = true;

                internal void SetMemoryAccountingEnabled() => MemoryAccountingEnabled = true;

                internal void SetPersist() => Persist = true;

                internal void SetSettingsPath(string value) => SettingsPath = value;

                internal void SetStrict() => Strict = true;

                internal void SetUri(Uri value) => Uri = value;
            }
        }
    }
}
