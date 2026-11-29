#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include shared/RiderFileLayout.cs

using System;
using System.IO;
using System.Threading;
using Squirix.Tools;

var toolDirectory = AppContext.GetData("EntryPointFileDirectoryPath") as string;
var repo = toolDirectory == null ? Environment.CurrentDirectory : Path.GetFullPath(Path.Join(toolDirectory, "..", ".."));
var pattern = await File.ReadAllTextAsync(Path.Join(repo, "build", "rider", "csharp-file-layout.xml"), CancellationToken.None).ConfigureAwait(false);
var solution = Path.Join(repo, "squirix.slnx.DotSettings");
var appData = Environment.GetEnvironmentVariable("APPDATA");
var entry = RiderFileLayout.EncodePattern(pattern);
await RiderFileLayout.UpsertAsync(solution, solution, appData, entry).ConfigureAwait(false);
await Console.Out.WriteLineAsync($"updated {solution}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
var global = RiderFileLayout.FindGlobal(appData);
if (global == null)
{
    await Console.Out.WriteLineAsync("skip missing Rider GlobalSettingsStorage.DotSettings".AsMemory(), CancellationToken.None).ConfigureAwait(false);
}
else
{
    await RiderFileLayout.UpsertAsync(global, solution, appData, entry).ConfigureAwait(false);
    await Console.Out.WriteLineAsync($"updated {global}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
}
