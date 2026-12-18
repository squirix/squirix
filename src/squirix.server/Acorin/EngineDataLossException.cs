using System;
using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server.Acorin;

/// <summary>Signals a malformed distributed cache policy inside Acorin.</summary>
[SuppressMessage("Design", "CA1064:Exceptions should be public", Justification = "The data-loss signal is translated at the server boundary.")]
[SuppressMessage("Major Code Smell", "S3871:Exception types should be public", Justification = "The data-loss signal belongs to the Acorin boundary.")]
internal sealed class EngineDataLossException : Exception
{
    internal EngineDataLossException()
    {
    }

    internal EngineDataLossException(string message)
        : base(message)
    {
    }

    internal EngineDataLossException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
