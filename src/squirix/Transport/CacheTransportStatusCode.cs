using Squirix.Transport.Wire;

namespace Squirix.Transport;

/// <summary>Classifies the outcome of a remote cache operation.</summary>
/// <remarks>The numeric values mirror the binary protocol status codes transmitted on the wire.</remarks>
public enum CacheTransportStatusCode
{
    /// <summary>The call succeeded.</summary>
    Ok = ProtocolStatusCode.Ok,

    /// <summary>The call was cancelled.</summary>
    Cancelled = ProtocolStatusCode.Cancelled,

    /// <summary>The failure was not classified.</summary>
    Unknown = ProtocolStatusCode.Unknown,

    /// <summary>A request argument was invalid.</summary>
    InvalidArgument = ProtocolStatusCode.InvalidArgument,

    /// <summary>The deadline expired.</summary>
    DeadlineExceeded = ProtocolStatusCode.DeadlineExceeded,

    /// <summary>The requested resource was absent.</summary>
    NotFound = ProtocolStatusCode.NotFound,

    /// <summary>The resource already existed.</summary>
    AlreadyExists = ProtocolStatusCode.AlreadyExists,

    /// <summary>The identity was forbidden from calling the operation.</summary>
    PermissionDenied = ProtocolStatusCode.PermissionDenied,

    /// <summary>The server could not admit the operation.</summary>
    ResourceExhausted = ProtocolStatusCode.ResourceExhausted,

    /// <summary>A required precondition did not hold.</summary>
    FailedPrecondition = ProtocolStatusCode.FailedPrecondition,

    /// <summary>The operation was aborted.</summary>
    Aborted = ProtocolStatusCode.Aborted,

    /// <summary>A request value exceeded its bounds.</summary>
    OutOfRange = ProtocolStatusCode.OutOfRange,

    /// <summary>The operation is not supported.</summary>
    Unimplemented = ProtocolStatusCode.Unimplemented,

    /// <summary>An internal error occurred.</summary>
    Internal = ProtocolStatusCode.Internal,

    /// <summary>The service is temporarily unavailable.</summary>
    Unavailable = ProtocolStatusCode.Unavailable,

    /// <summary>The response indicates unrecoverable data loss.</summary>
    DataLoss = ProtocolStatusCode.DataLoss,

    /// <summary>The endpoint rejected the credentials.</summary>
    Unauthenticated = ProtocolStatusCode.Unauthenticated,
}
