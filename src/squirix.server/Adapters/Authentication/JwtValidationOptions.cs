using System;
using System.Collections.Generic;

namespace Squirix.Server.Adapters.Authentication;

internal sealed class JwtValidationOptions
{
    internal IReadOnlyList<string> AdditionalIssuers { get; set; } = [];

    internal string? Audience { get; set; }

    internal string? Issuer { get; set; }

    internal IJwtMetadataSource? Metadata { get; set; }

    internal bool RequireHttpsMetadata { get; set; }

    internal JwtVerificationKey? SigningKey { get; set; }

    internal bool AcceptsIssuer(string issuer, JwtMetadata? metadata)
    {
        if (string.IsNullOrEmpty(issuer))
            return false;
        if (string.Equals(issuer, Issuer, StringComparison.Ordinal) || string.Equals(issuer, metadata?.Issuer, StringComparison.Ordinal))
            return true;
        for (var i = 0; i < AdditionalIssuers.Count; i++)
        {
            var alternate = AdditionalIssuers[i];
            if (string.Equals(issuer, alternate, StringComparison.Ordinal))
                return true;
        }

        return false;
    }
}
