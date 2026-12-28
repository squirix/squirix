using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using static Squirix.Tools.Evidence;

namespace Squirix.Tools;

/// <summary>Validates recorded operations before offline replay.</summary>
internal static partial class Replay
{
    internal static async Task RunAsync(string[] args)
    {
        ValidateArguments(args);
        var conditional = Same(args[0], "conditional");
        var single = Same(args[0], "single");
        var root = Path.GetFullPath(single ? Path.GetDirectoryName(Path.GetFullPath(args[1]))! : Option(args, "--root"));
        var output = Path.Join(root, conditional ? "conditional-replay" : "knossos");
        if (single || Array.IndexOf(args, "--output") >= 0)
        {
            output = Path.GetFullPath(Option(args, "--output"));
            var relative = Path.GetRelativePath(root, output);
            Require(single || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal) || Path.IsPathRooted(relative), "Choose a directory outside archived input");
            for (var dir = new DirectoryInfo(output).Parent; dir != null; dir = dir.Parent)
                Require(dir.LinkTarget == null, "Replay output must not follow directory links");
        }

        Require(!Directory.Exists(output) && !File.Exists(output), "Replay output already exists");
        _ = Directory.CreateDirectory(output);
        var report = new JsonObject { ["verdict"] = "BLOCKED" };
        try
        {
            var timeout = Array.IndexOf(args, "--timeout") < 0 ? 120 : int.Parse(Option(args, "--timeout"), CultureInfo.InvariantCulture);
            Require(timeout > 0, "Invalid timeout");
            var inputs = new List<Input>(16);
            if (single)
            {
                var bytes = await File.ReadAllBytesAsync(args[1], CancellationToken.None).ConfigureAwait(false);
                report["inputSha256"] = Digest(bytes);
                inputs.Add(new Input("input.history.json", bytes));
            }
            else if (conditional)
            {
                var versioned = Array.IndexOf(args, "--versioned") >= 0;
                var files = versioned ? Directory.GetFiles(root, "versioned-rf*.jsonl") : ParallelHistories(root);
                Array.Sort(files, StringComparer.Ordinal);
                if (versioned)
                    Require(files.Length == 2, "Incomplete versioned history set");
                inputs.AddRange(ConditionalControls());
                for (var i = 0; i < files.Length; i++)
                {
                    var rf = i == 0 ? 3 : 5;
                    var name = Path.GetFileName(files[i]);
                    Require(!versioned || Same(name, $"versioned-rf{rf}.jsonl"), "Wrong versioned history");
                    var bytes = await File.ReadAllBytesAsync(files[i], CancellationToken.None).ConfigureAwait(false);
                    var lines = new UTF8Encoding(false, true).GetString(bytes).TrimEnd().ReplaceLineEndings("\n").Split('\n');
                    inputs.Add(new Input(name, bytes, true, Conditional(lines, versioned, rf)));
                }
            }
            else
            {
                await CollectAsync(args, root, inputs, report).ConfigureAwait(false);
            }

            await CheckAsync(output, report, inputs, Option(args, "--classpath-file"), timeout).ConfigureAwait(false);
            report["verdict"] = "PASS";
        }
        catch (Exception failure)
        {
            report["error"] = failure.ToString();
            throw;
        }
        finally
        {
            await ToolJson.WriteAsync(Path.Join(output, "report.json"), report, CancellationToken.None).ConfigureAwait(false);
        }
    }

    internal static async Task CollectAsync(string[] args, string root, List<Input> inputs, JsonObject report)
    {
        var revision = Option(args, "--revision");
        Require(Revision(revision), "Expected full revision");
        report["revision"] = revision;
        if (Array.IndexOf(args, "--geometry") >= 0)
        {
            Require(Array.IndexOf(args, "--replicas") < 0, "Ambiguous campaign");
            var marker = await File.ReadAllBytesAsync(Path.Join(root, "..", "revision.json"), CancellationToken.None).ConfigureAwait(false);
            var meta = Parse(marker);
            Require(Same(meta.Text("tested"), revision) && Same(meta.Text("schedules"), "fixed-regression"), "Wrong geometry revision or schedule");
            report["workload"] = "geometry";
            report["revisionFileSha256"] = Digest(marker);
            await Campaign.GeometryAsync(root, 3, inputs).ConfigureAwait(false);
            await Campaign.GeometryAsync(root, 5, inputs).ConfigureAwait(false);
            return;
        }

        var rf = int.Parse(Option(args, "--replicas"), CultureInfo.InvariantCulture);
        Require(rf is 3 or 5, "Invalid RF");
        var seed = BigInteger.Parse(Option(args, "--seed"), CultureInfo.InvariantCulture);
        report["seed"] = JsonNode.Parse(seed.ToString(CultureInfo.InvariantCulture));
        report["replicas"] = rf;
        var ids = new HashSet<Guid>();
        var clusters = new JsonObject();
        var plans = new JsonObject();
        var schedules = new JsonObject();
        report["clusters"] = clusters;
        report["plans"] = plans;
        report["schedules"] = schedules;
        foreach (var (name, scenario) in new[] { ("run", "chaos"), ("leader-exit", "leader-exit"), ("dns-loss", "leader-dns-loss") })
        {
            var folder = Path.Join(root, name);
            var bytes = await File.ReadAllBytesAsync(Path.Join(folder, "run.json"), CancellationToken.None).ConfigureAwait(false);
            var run = Parse(bytes);
            var windows = Campaign.Schedule(run, rf, revision, scenario, seed);
            var id = Guid.Parse(run.Text("cluster_id"));
            Require(id != Guid.Empty && ids.Add(id), "Missing or reused cluster");
            clusters[name] = id.ToString("N");
            schedules[name] = Digest(bytes);
            var canonical = new JsonArray();
            foreach (var step in run.Rows("schedule"))
                Append(canonical, new JsonObject { ["kind"] = step.Text("kind"), ["nodes"] = JsonNode.Parse(step.GetProperty("nodes").GetRawText()) });

            plans[name] = Digest(Encoding.UTF8.GetBytes(canonical.ToJsonString()));
            await Campaign.ProcessAsync(Path.Join(folder, "control"), name, run, windows, rf, inputs).ConfigureAwait(false);
        }

        var handoff = Path.Join(root, "dynamic-handoff");
        var count = Directory.Exists(handoff) ? Directory.GetFiles(handoff, "*.history.json", SearchOption.AllDirectories).Length : 0;
        Require(count == (rf == 3 ? 4 : 0), "Unexpected handoff histories");
        if (rf == 3)
        {
            var marker = await LoadAsync(Path.Join(handoff, "revision.json")).ConfigureAwait(false);
            Require(Same(marker.Text("tested"), revision) && Same(marker.Text("runtime"), "linux") && Same(marker.Text("workload"), "dynamic-correctness-rf3-rf5"), "Wrong handoff revision");
            await Campaign.HandoffAsync(handoff, 3, inputs).ConfigureAwait(false);
            await Campaign.HandoffAsync(handoff, 5, inputs).ConfigureAwait(false);
        }

        var hashes = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in System.Runtime.InteropServices.CollectionsMarshal.AsSpan(inputs))
            Require(hashes.Add(Digest(item.Bytes)), "Reused real history");
    }

    private static void ValidateArguments(string[] args)
    {
        Require(args.Length >= 2, "Expected single <history>, conditional or batch");
        var options = new HashSet<string>(StringComparer.Ordinal) { "--timeout", "--classpath-file" };
        switch (args[0])
        {
            case "single":
                _ = options.Add("--output");
                break;
            case "conditional":
                options.UnionWith(["--root", "--versioned"]);
                break;
            case "batch":
                options.UnionWith(["--root", "--output", "--replicas", "--seed", "--revision", "--geometry"]);
                break;
            default:
                throw new InvalidDataException("Expected single, conditional or batch");
        }

        var i = Same(args[0], "single") ? 2 : 1;
        while (i < args.Length)
        {
            var key = args[i];
            i++;
            Require(options.Remove(key), $"Unknown or repeated argument {key}");
            if (Same(key, "--geometry") || Same(key, "--versioned"))
                continue;

            Require(i < args.Length && !args[i].StartsWith("--", StringComparison.Ordinal), $"Missing value for {key}");
            i++;
        }

        Require(!options.Contains("--classpath-file"), "Missing --classpath-file");
    }

    private static string Digest(byte[] bytes) => Convert.ToHexStringLower(SHA256.HashData(bytes));

    private static string Source([CallerFilePath] string file = "")
    {
        var folder = Path.GetDirectoryName(file)!;
        return Directory.Exists(folder) ? folder : Path.GetFullPath("tools/ci/knossos");
    }

    private static async Task CheckAsync(string output, JsonObject report, List<Input> inputs, string classpath, int timeout)
    {
        Require(inputs.Count > 0, "Missing real inputs");
        var cases = new JsonArray();
        var histories = new JsonArray();
        var manifest = new JsonArray();
        inputs.InsertRange(0, Controls());
        for (var i = 0; i < inputs.Count; i++)
        {
            var item = inputs[i];
            var path = Path.Join(output, item.Name);
            using var file = File.OpenHandle(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            await RandomAccess.WriteAsync(file, item.Bytes, 0, CancellationToken.None).ConfigureAwait(false);

            var registers = item.Registers ?? ConvertHistory(Parse(item.Bytes));
            Require(registers.Count > 0 && (!item.Name.EndsWith(".control.json", StringComparison.Ordinal) || registers.Count == 1), item.Name);
            Append(manifest, new JsonObject { ["path"] = item.Name, ["sha256"] = Digest(item.Bytes), ["expected"] = item.Expected });
            foreach (var register in registers)
            {
                Append(cases, new JsonObject
                {
                    ["path"] = item.Name,
                    ["key"] = register!["key"]!.GetValue<string>(),
                    ["namespace"] = register["namespace"]!.GetValue<string>(),
                    ["events"] = register["events"]!.AsArray().Count,
                    ["expected"] = item.Expected ? "PASS" : "REJECT",
                });
            }

            while (registers.Count > 0)
            {
                var itemCase = registers[0];
                registers.RemoveAt(0);
                histories.Add(itemCase);
            }
        }

        var casesFile = Path.Join(output, "cases.json");
        await ToolJson.WriteAsync(casesFile, manifest, CancellationToken.None).ConfigureAwait(false);
        report["manifestSha256"] = Digest(await File.ReadAllBytesAsync(casesFile, CancellationToken.None).ConfigureAwait(false));
        var events = Path.Join(output, "events.edn");
        var data = Encoding.UTF8.GetBytes(Edn(histories));
        await File.WriteAllBytesAsync(events, data, CancellationToken.None).ConfigureAwait(false);
        report["eventsSha256"] = Digest(data);
        report["cases"] = cases;
        var cp = (await File.ReadAllTextAsync(classpath, CancellationToken.None).ConfigureAwait(false)).Trim();
        await DependenciesAsync(report, cp).ConfigureAwait(false);
        cp = string.Join(Path.PathSeparator, Array.ConvertAll(cp.Split(Path.PathSeparator), Path.GetFullPath));
        var start = ToolCommand.StartInfo(["java", "-Dfile.encoding=UTF-8", "-cp", cp, "clojure.main", Path.Join(Source(), "check.clj"), events], output);
        using var process = new Process { StartInfo = start };
        var stdout = Path.Join(output, "knossos.out");
        var log = File.Create(stdout);
        await using (log.ConfigureAwait(false))
        {
            var errors = File.Create(Path.Join(output, "knossos.err"));
            await using (errors.ConfigureAwait(false))
                await CaptureAsync(process, log, errors, timeout).ConfigureAwait(false);
        }

        Require(process.ExitCode == 0, $"Knossos exited with {process.ExitCode}");
        using var reader = new StreamReader(stdout, new UTF8Encoding(false, true));
        var index = 0;
        while (await reader.ReadLineAsync(CancellationToken.None).ConfigureAwait(false) is { } line)
        {
            if (!line.StartsWith("KNOSSOS ", StringComparison.Ordinal))
                continue;

            Require(index < cases.Count, "Extra verdicts");
            var entry = cases[index]!;
            entry["actual"] = line;
            Require(Same(line, $"KNOSSOS {index} {entry["expected"]}"), $"Unexpected verdict {line}");
            index++;
        }

        Require(index == cases.Count, "Missing verdicts");
    }

    private static async Task CaptureAsync(Process process, FileStream log, FileStream errors, int timeout)
    {
        Require(process.Start(), "Could not start JVM");
        var read = process.StandardOutput.BaseStream.CopyToAsync(log, CancellationToken.None);
        var error = process.StandardError.BaseStream.CopyToAsync(errors, CancellationToken.None);
        try
        {
            await ToolCommand.WaitAsync(process, TimeSpan.FromSeconds(timeout), CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            await Task.WhenAll(read, error).ConfigureAwait(false);
        }
    }

    private static async Task DependenciesAsync(JsonObject report, string cp)
    {
        var jars = cp.Split(Path.PathSeparator);
        using var reader = XmlReader.Create(Path.Join(Source(), "pom.xml"), new XmlReaderSettings { Async = true });
        while (await reader.ReadAsync().ConfigureAwait(false))
        {
            if (reader.NodeType != XmlNodeType.Element || !Same(reader.LocalName, "dependency"))
                continue;

            using var entry = reader.ReadSubtree();
            Require(entry.ReadToFollowing("artifactId"), "Missing dependency name");
            var id = await entry.ReadElementContentAsStringAsync().ConfigureAwait(false);
            Require(entry.ReadToFollowing("version"), "Missing pinned dependency");
            report[id] = await entry.ReadElementContentAsStringAsync().ConfigureAwait(false);
        }

        foreach (var name in new[] { "knossos", "clojure" })
        {
            var matches = new List<string>(1);
            foreach (var jar in jars)
            {
                if (Path.GetFileName(jar).StartsWith(name + "-", StringComparison.Ordinal))
                    matches.Add(jar);
            }

            Require(matches.Count == 1 && Same(Path.GetFileName(matches[0]), $"{name}-{report[name]}.jar"), $"Missing or ambiguous {name}");
        }

        var dependencies = new JsonArray();
        foreach (var file in jars)
        {
            Require(file.EndsWith(".jar", StringComparison.Ordinal), "Invalid classpath");
            var bytes = await File.ReadAllBytesAsync(file, CancellationToken.None).ConfigureAwait(false);
            Append(dependencies, new JsonObject { ["jar"] = Path.GetFileName(file), ["sha256"] = Digest(bytes) });
        }

        report["dependencies"] = dependencies;
    }

    internal sealed record Input(string Name, byte[] Bytes, bool Expected = true, JsonArray? Registers = null);
}
