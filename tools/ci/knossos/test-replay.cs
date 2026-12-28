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
#:include SampleHistory.cs
#:include SampleArchive.cs
#:include ConversionChecks.cs
#:include ArchiveChecks.cs
#:include GeometryChecks.cs

using System.IO;
using Squirix.Tools;

ConversionChecks.Verify();
var temp = Directory.CreateTempSubdirectory("squirix-replay-");
try
{
    await GeometryChecks.VerifyAsync(temp.FullName).ConfigureAwait(false);
    await ArchiveChecks.VerifyAsync(temp.FullName, 3).ConfigureAwait(false);
    await ArchiveChecks.VerifyAsync(temp.FullName, 5).ConfigureAwait(false);
}
finally
{
    temp.Delete(true);
}
