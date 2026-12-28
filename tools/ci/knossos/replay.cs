#!/usr/bin/env dotnet
#:property TargetFramework=net11.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ../Evidence.cs
#:include ../../chaos/ChaosSchedule.cs
#:include ../../internal/shared/ToolCommand.cs
#:include ../../internal/shared/ToolJson.cs
#:include ObserverOrder.cs
#:include Replay.History.cs
#:include Replay.Controls.cs
#:include Replay.Conditional.cs
#:include Replay.Effects.cs
#:include Replay.Geometry.cs
#:include Replay.Process.cs
#:include Replay.Runner.cs

using System;
using System.Threading;
using Squirix.Tools;

try
{
    await Replay.RunAsync(args).ConfigureAwait(false);
    return 0;
}
catch (Exception failure)
{
    await Console.Error.WriteLineAsync(failure.ToString().AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 1;
}
