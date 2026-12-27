using System;
using System.IO;
using TUnit.Core;

namespace Squirix.Server.TestKit.Diagnostics;

/// <summary>Routes diagnostics to the current test or to the process streams for standalone benchmarks.</summary>
internal static class TestLog
{
    internal static TextWriter Output => TestContext.Current?.OutputWriter ?? Console.Out;

    internal static void Suppressed(string context, Exception exception)
    {
        var message = $"[squirix-testkit] {context}{Environment.NewLine}{exception}";
        if (TestContext.Current is { } test)
            test.Output.WriteError(message);
        else
            Console.Error.WriteLine(message);
    }
}
