extern alias Sdk;

using System;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Fixtures;

/// <summary>Concise factories for <see cref="CacheSdk.CacheEntryOptions" /> used across integration tests.</summary>
internal static class Expiry
{
    /// <summary>Creates options that expire at the supplied absolute point in time.</summary>
    /// <param name="when">Absolute expiry time.</param>
    /// <returns>Cache entry options.</returns>
    internal static CacheSdk.CacheEntryOptions At(DateTimeOffset when) => new() { ExpiresAt = when };

    /// <summary>Creates options that expire after the supplied relative duration.</summary>
    /// <param name="after">Time until expiry.</param>
    /// <returns>Cache entry options.</returns>
    internal static CacheSdk.CacheEntryOptions In(TimeSpan after) => new() { Expiration = after };
}
