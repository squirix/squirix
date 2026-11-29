namespace Squirix.Server.Adapters.Authentication;

internal readonly record struct TrustEvidence(string Issuer, JwtVerificationKey SigningKey);
