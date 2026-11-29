#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

// The notes workflow includes client_run in its run title and publishes release-notes-{version} with {new-tag}.md.
var options = new Dictionary<string, string>(StringComparer.Ordinal);
for (var i = 0; i + 1 < args.Length; i += 2)
    options[args[i]] = args[i + 1];

string[] required = ["--notes-repo", "--project", "--source-repo", "--base-branch", "--new-tag", "--prev-tag", "--version", "--workflow", "--client-run", "--output"];
foreach (var name in required)
{
    if (!options.ContainsKey(name))
    {
        await ErrorAsync($"Missing required option {name}.").ConfigureAwait(false);
        return 2;
    }
}

var timeout = 720;
if ((args.Length % 2) != 0
    || (options.TryGetValue("--timeout-secs", out var seconds) && !int.TryParse(seconds, CultureInfo.InvariantCulture, out timeout)))
{
    await ErrorAsync("Expected name/value pairs and an integer --timeout-secs.").ConfigureAwait(false);
    return 2;
}

var token = Environment.GetEnvironmentVariable("RELEASE_NOTES_TOKEN");
var project = options["--project"];
var source = options["--source-repo"];
var noteRepo = options["--notes-repo"];
var workflow = options["--workflow"];
var newTag = options["--new-tag"];
var previousTag = options["--prev-tag"];
var version = options["--version"];
var clientRun = options["--client-run"];
var output = Path.GetFullPath(options["--output"]);
if (string.IsNullOrEmpty(token))
    return await FallbackAsync("RELEASE_NOTES_TOKEN is not configured").ConfigureAwait(false);

var earliest = TimeProvider.System.GetUtcNow().AddMinutes(-2);
try
{
    string[] dispatch = [
        "workflow", "run", "--repo", noteRepo, "--ref", "main", workflow,
        "-f", $"project={project}",
        "-f", $"source_repo={source}",
        "-f", $"base_branch={options["--base-branch"]}",
        "-f", $"new_tag={newTag}",
        "-f", $"prev_tag={previousTag}",
        "-f", $"version={version}",
        "-f", $"client_run={clientRun}",
    ];
    _ = await RunGhAsync(dispatch, token).ConfigureAwait(false);
}
catch (Exception error) when (error is InvalidOperationException or Win32Exception)
{
    return await FallbackAsync($"Could not dispatch the notes workflow: {error.Message}").ConfigureAwait(false);
}

var timer = Stopwatch.StartNew();
var titlePattern = new Regex($@"(?<!\d){Regex.Escape(clientRun)}(?!\d)", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
while (timer.Elapsed < TimeSpan.FromSeconds(timeout))
{
    var run = await FindRunAsync(token).ConfigureAwait(false);
    if (string.Equals(run?["status"]?.GetValue<string>(), "completed", StringComparison.Ordinal))
    {
        var runId = run!["databaseId"]!.ToString();
        var conclusion = run["conclusion"]?.GetValue<string>();
        if (!string.Equals(conclusion, "success", StringComparison.Ordinal))
            return await FallbackAsync($"Notes run {runId} ended with {conclusion}").ConfigureAwait(false);

        if (await DownloadAsync(runId, token).ConfigureAwait(false))
        {
            await OutputAsync($"Draft notes from run {runId} written to {output}.").ConfigureAwait(false);
            return 0;
        }

        return await FallbackAsync($"Could not download notes artifact from run {runId}").ConfigureAwait(false);
    }

    await Task.Delay(TimeSpan.FromSeconds(20), TimeProvider.System, CancellationToken.None).ConfigureAwait(false);
}

return await FallbackAsync("Timed out waiting for the notes run").ConfigureAwait(false);

async Task<int> FallbackAsync(string reason)
{
    await ErrorAsync($"::warning::{reason}; using static fallback notes.").ConfigureAwait(false);
    var lines = new List<string>
    {
        "## Summary",
        string.Empty,
        "TODO: describe what shipped and why in 1-3 sentences.",
        string.Empty,
        "## Changes",
        string.Empty,
        "- Change: TODO: automatic notes unavailable; curate from the changelog link below",
        string.Empty,
        "## Install",
        string.Empty,
    };
    if (string.Equals(project, "squirix", StringComparison.Ordinal))
    {
        lines.AddRange([
            $"dotnet add package squirix --version {version}",
            $"dotnet add package squirix.server --version {version}",
            $"dotnet tool install --global squirix.server.tool --version {version}",
            string.Empty,
            "## Links",
            string.Empty,
            $"- [Release notes](https://github.com/{source}/blob/main/docs/release-notes/{newTag}.md)",
            "- [NuGet profile](https://www.nuget.org/profiles/squirix)",
        ]);
    }
    else
    {
        lines.AddRange([
            $"- TODO: add install instructions for {project} {version}",
            string.Empty,
            "## Links",
            string.Empty,
            $"- TODO: add release notes link for {project} {newTag}",
        ]);
    }

    lines.Add($"- Full changelog: [{previousTag}...{newTag}](https://github.com/{source}/compare/{previousTag}...{newTag})");
    _ = Directory.CreateDirectory(Path.GetDirectoryName(output)!);
    await File.WriteAllTextAsync(output, string.Join(Environment.NewLine, lines) + Environment.NewLine, CancellationToken.None).ConfigureAwait(false);
    await OutputAsync($"Static fallback notes written to {output}.").ConfigureAwait(false);
    return 0;
}

async Task<JsonNode?> FindRunAsync(string credential)
{
    try
    {
        string[] list = [
            "run", "list", "--repo", noteRepo, "--workflow", workflow,
            "--limit", "50", "--json", "databaseId,event,displayTitle,status,conclusion,createdAt",
        ];
        var text = await RunGhAsync(list, credential).ConfigureAwait(false);
        var runs = JsonNode.Parse(string.IsNullOrWhiteSpace(text) ? "[]" : text)!.AsArray();
        JsonNode? newest = null;
        var created = default(DateTimeOffset);
        foreach (var run in runs)
        {
            if (string.Equals(run?["event"]?.GetValue<string>(), "workflow_dispatch", StringComparison.Ordinal)
                && run != null
                && titlePattern.IsMatch(run["displayTitle"]?.GetValue<string>() ?? string.Empty)
                && DateTimeOffset.TryParse(run["createdAt"]?.GetValue<string>(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var stamp)
                && stamp >= earliest && stamp > created)
            {
                newest = run;
                created = stamp;
            }
        }

        return newest;
    }
    catch (Exception error) when (error is InvalidOperationException or Win32Exception or System.Text.Json.JsonException)
    {
        await ErrorAsync($"::warning::Could not list notes runs: {error.Message}.").ConfigureAwait(false);
        return null;
    }
}

async Task<bool> DownloadAsync(string runId, string credential)
{
    var temporary = Directory.CreateTempSubdirectory("release-notes-");
    try
    {
        string[] download = [
            "run", "download", "--repo", noteRepo, runId,
            "--name", $"release-notes-{version}", "--dir", temporary.FullName,
        ];
        _ = await RunGhAsync(download, credential).ConfigureAwait(false);
        var candidate = new FileInfo(Path.Join(temporary.FullName, $"{newTag}.md"));
        if (candidate.Exists && candidate.Length > 0)
        {
            _ = Directory.CreateDirectory(Path.GetDirectoryName(output)!);
            File.Copy(candidate.FullName, output, true);
            return true;
        }

        await ErrorAsync($"::warning::Expected artifact file {newTag}.md missing or empty in run {runId}.").ConfigureAwait(false);
        return false;
    }
    catch (Exception error) when (error is InvalidOperationException or Win32Exception or IOException or UnauthorizedAccessException)
    {
        await ErrorAsync($"::warning::Could not download notes artifact from run {runId}: {error.Message}.").ConfigureAwait(false);
        return false;
    }
    finally
    {
        try
        {
            temporary.Delete(true);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            await ErrorAsync($"::warning::Could not clean up the release notes download: {error.Message}.").ConfigureAwait(false);
        }
    }
}

static async Task<string> RunGhAsync(string[] arguments, string credential)
{
    var start = new ProcessStartInfo
    {
        FileName = "gh",
        RedirectStandardOutput = true,
        RedirectStandardError = true,
        UseShellExecute = false,
    };
    start.Environment["GH_TOKEN"] = credential;
    foreach (var argument in arguments)
        start.ArgumentList.Add(argument);

    using var process = new Process { StartInfo = start };
    if (!process.Start())
        throw new InvalidOperationException("Could not start gh.");
    var stdout = process.StandardOutput.ReadToEndAsync(CancellationToken.None);
    var stderr = process.StandardError.ReadToEndAsync(CancellationToken.None);
    await process.WaitForExitAsync(CancellationToken.None).ConfigureAwait(false);
    var error = await stderr.ConfigureAwait(false);
    var text = await stdout.ConfigureAwait(false);
    return process.ExitCode == 0 ? text : GhError(process.ExitCode, error);
}

static string GhError(int code, string error)
{
    throw new InvalidOperationException($"gh exited with code {code}: {error.Trim()}");
}

static Task ErrorAsync(string text)
{
    return Console.Error.WriteLineAsync(text.AsMemory(), CancellationToken.None);
}

static Task OutputAsync(string text)
{
    return Console.Out.WriteLineAsync(text.AsMemory(), CancellationToken.None);
}
