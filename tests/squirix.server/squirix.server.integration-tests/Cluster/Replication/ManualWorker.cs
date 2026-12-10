using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.TestKit;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Leaves a manually scheduled worker out of the host lifecycle before any services start.</summary>
internal static class ManualWorker
{
    internal static void Suppress<T>(TestServiceCollection services)
        where T : NodeWorkerBase
    {
        for (var index = 0; index < services.Count; index++)
        {
            var registration = services[index];
            if (registration.ServiceType == typeof(INodeService) && registration.ImplementationFactory is { } original)
                services[index] = registration with { ImplementationFactory = new ScheduledFactory<T>(original).Create };
        }
    }

    private sealed record ScheduledFactory<T>(Func<IServiceProvider, object?> Original)
        where T : NodeWorkerBase
    {
        internal object? Create(IServiceProvider provider)
        {
            var service = Original(provider);
            if (service is not T worker)
                return service;

            worker.Dispose();
            return InactiveService.Instance;
        }
    }

    private sealed class InactiveService : INodeService
    {
        internal static readonly InactiveService Instance = new();

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
