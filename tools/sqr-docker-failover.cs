#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include internal/shared/ToolCommand.cs
#:include internal/shared/ToolJson.cs
#:include internal/shared/DockerFailover.cs

using System;
using System.IO;
using System.Threading;
using Squirix.Tools;

if (args.Length != 0)
{
    var help = args.Length == 1 && (string.Equals(args[0], "--help", StringComparison.OrdinalIgnoreCase) ||
                                   string.Equals(args[0], "-h", StringComparison.OrdinalIgnoreCase) ||
                                   string.Equals(args[0], "-?", StringComparison.OrdinalIgnoreCase));
    var writer = help ? Console.Out : Console.Error;
    await writer.WriteLineAsync("Run a local failover scenario with Docker Compose.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    await writer.WriteLineAsync("Usage: dotnet run --file tools/sqr-docker-failover.cs --".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return help ? 0 : 1;
}

var toolDirectory = AppContext.GetData("EntryPointFileDirectoryPath") as string;
var root = toolDirectory == null ? Environment.CurrentDirectory : Path.GetFullPath(Path.Join(toolDirectory, ".."));
var project = $"squirix-failover-{Guid.NewGuid():N}"[..29];
var output = Path.Join(root, "artifacts", "docker-failover", project);
_ = Directory.CreateDirectory(output);
var demo = new DockerFailover(root, project, output, ToolCommand.RunAsync);
await demo.RunAsync(CancellationToken.None).ConfigureAwait(false);
return 0;
