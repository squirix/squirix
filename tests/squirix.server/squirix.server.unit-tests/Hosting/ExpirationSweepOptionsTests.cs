using System.Threading.Tasks;
using Squirix.Server.Attributes;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Verifies the public background expiry interval.</summary>
[Immutable]
public sealed class ExpirationSweepOptionsTests
{
    /// <summary>Disables the worker by default and preserves subsecond settings when copied.</summary>
    [Test]
    public async Task SweepRequiresOptIn()
    {
        var target = new SquirixServerOptions();
        _ = await Assert.That(target.ExpirationSweepIntervalMilliseconds).IsEqualTo(-1);
        Configurator.CopyOptions(new SquirixServerOptions { ExpirationSweepIntervalMilliseconds = 1 }, target);
        _ = await Assert.That(target.ExpirationSweepIntervalMilliseconds).IsEqualTo(1);
    }

    /// <summary>Accepts the disabled sentinel and positive millisecond intervals.</summary>
    /// <param name="milliseconds">The public interval value.</param>
    /// <param name="valid">Whether the server accepts the interval.</param>
    [Test]
    [Arguments(-2, false)]
    [Arguments(-1, true)]
    [Arguments(0, false)]
    [Arguments(1, true)]
    public async Task ValidatesInterval(int milliseconds, bool valid)
    {
        var options = new SquirixServerOptions { ExpirationSweepIntervalMilliseconds = milliseconds };
        _ = await Assert.That(options.TryValidate(out _)).IsEqualTo(valid);
    }
}
