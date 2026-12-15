using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit.Logging;

namespace Squirix.Server.TestKit.Hosting;

internal static class TestNodeBuilder
{
    extension(TestServiceCollection services)
    {
        internal ServerApplication BuildNode()
        {
            services.AddDefaultSingleton<TimeProvider>(static _ => TimeProvider.System);
            return ServerApplication.FromProvider(services.BuildServiceProvider());
        }

        internal async Task<TestServiceCollection> ConfigureNodeAsync(
            Action<SquirixServerOptions>? configure = null,
            string? settingsPath = null,
            bool loadDiscoveredSettings = true,
            Action<CompositionArgs>? configureComposition = null,
            CancellationToken cancellationToken = default)
        {
            var options = await Configurator.CreateHostingOptionsAsync(configure, settingsPath, loadDiscoveredSettings, cancellationToken).ConfigureAwait(false);

            // Parallel test hosts share loopback and need different ports.
            if (options.Resp is { Enabled: true, Port: RespOptions.DefaultPort } resp)
                options.Resp = new RespOptions { BindAddress = resp.BindAddress, Port = 0 };

            await TestNodeServices.ConfigureNodeAsync(services, options, configureComposition, cancellationToken).ConfigureAwait(false);
            return services;
        }
    }

    internal static TestServiceCollection CreateServices(bool consoleLogging = true)
    {
        var services = new TestServiceCollection();
        services.AddDefaultSingleton<IServerLoggerFactory>(_ => new TestHostLoggerFactory(consoleLogging));
        TestNodeServices.AddLifetime(services);
        return services;
    }
}
