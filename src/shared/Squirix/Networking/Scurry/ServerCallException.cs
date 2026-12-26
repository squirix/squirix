using System;
using System.Runtime.InteropServices;

namespace Squirix.Networking.Scurry;

/// <summary>A failed server operation with the status and application metadata visible to its caller.</summary>
internal sealed class ServerCallException : Exception
{
    public ServerCallException()
        : this(string.Empty)
    {
    }

    internal ServerCallException(string message)
        : this(FrameStatus.Unknown, message)
    {
    }

    internal ServerCallException(string message, Exception innerException)
        : this(FrameStatus.Unknown, message, innerException)
    {
    }

    internal ServerCallException(FrameStatus statusCode, string detail, Exception? cause = null)
        : this(statusCode, new BinaryCallError { Detail = detail }, cause)
    {
    }

    internal ServerCallException(FrameStatus statusCode, BinaryCallError error, Exception? cause = null)
        : base(error.Detail, cause)
    {
        StatusCode = statusCode;
        Error = error;
    }

    internal BinaryCallError Error { get; }

    internal bool RefusedBeforeAppend { get; init; }

    internal FrameStatus StatusCode { get; }

    internal string? FindTrailer(string key)
    {
        foreach (var trailer in CollectionsMarshal.AsSpan(Error.Trailers))
        {
            if (trailer.ValueCase == BinaryCallError.Types.Trailer.ValueOneofCase.Text && string.Equals(trailer.Key, key, StringComparison.OrdinalIgnoreCase))
                return trailer.Text;
        }

        return null;
    }
}
