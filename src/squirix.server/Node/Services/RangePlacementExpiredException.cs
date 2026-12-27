using System;
using System.Threading;

namespace Squirix.Server.Node.Services;

/// <summary>Definite refusal before any WAL append was attempted. The prepared index remains reusable.</summary>
internal sealed class RangePlacementExpiredException : OperationCanceledException
{
    internal RangePlacementExpiredException()
        : base("Placement observation expired before catalog append.")
    {
    }

    internal RangePlacementExpiredException(string message)
        : base(message)
    {
    }

    internal RangePlacementExpiredException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    internal RangePlacementExpiredException(CancellationToken cancellationToken)
        : base(cancellationToken)
    {
    }

    internal RangePlacementExpiredException(string message, CancellationToken cancellationToken)
        : base(message, cancellationToken)
    {
    }

    internal RangePlacementExpiredException(string message, Exception innerException, CancellationToken cancellationToken)
        : base(message, innerException, cancellationToken)
    {
    }
}
