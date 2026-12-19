using System;

namespace Squirix.Server.Acorin;

/// <summary>Signals a malformed distributed cache policy inside Acorin.</summary>
internal sealed class DataLossException : Exception
{
    internal DataLossException()
    {
    }

    internal DataLossException(string message)
        : base(message)
    {
    }

    internal DataLossException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
