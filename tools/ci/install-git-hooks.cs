#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ToolProcess.cs

using Squirix.Tools;

_ = await ToolProcess.RunAsync("git", ["config", "core.hooksPath", ".githooks"]).ConfigureAwait(false);
