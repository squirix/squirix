using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Adapters.Authentication;

internal interface IJwtMetadataSource
{
    TimeSpan LastKnownGoodLifetime { get; }

    bool UseLastKnownGoodConfiguration { get; }

    Task<JwtMetadata> GetConfigurationAsync(CancellationToken cancellationToken);

    void RequestRefresh();
}
