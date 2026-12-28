namespace Squirix.Server.Clustering;

/// <summary>Access granted for one HTTPS cluster read.</summary>
public enum ReadAccess
{
    /// <summary>The supplied bearer token is invalid or expired.</summary>
    Unauthenticated = 0,

    /// <summary>The authenticated principal cannot read this cluster.</summary>
    Forbidden = 1,

    /// <summary>The principal may read cluster state without advertised addresses.</summary>
    Read = 2,

    /// <summary>The principal may also inspect advertised peer and client origins.</summary>
    ReadWithAddresses = 3,
}
