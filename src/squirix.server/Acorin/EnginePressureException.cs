using System;
using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server.Acorin;

/// <summary>Signals that Acorin admission rejected an operation under critical memory pressure.</summary>
[SuppressMessage("Design", "CA1064:Exceptions should be public", Justification = "The pressure signal is handled directly at the server boundary and is not an exported exception.")]
[SuppressMessage("Major Code Smell", "S3871:Exception types should be public", Justification = "The pressure signal belongs to the Acorin boundary.")]
internal sealed class EnginePressureException : Exception
{
    internal const string StableDetail = "The cache rejected this operation because estimated cache memory usage is critical.";

    internal EnginePressureException()
        : base(StableDetail)
    {
    }

    internal EnginePressureException(string message)
        : base(message)
    {
    }

    internal EnginePressureException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    internal EnginePressureException(string message, long? backingWriteLimit)
        : this(message)
    {
        BackingWriteLimit = backingWriteLimit;
    }

    internal EnginePressureException(bool wasCritical, bool isTryAdd)
        : this()
    {
        WasCritical = wasCritical;
        IsTryAdd = isTryAdd;
    }

    internal long? BackingWriteLimit { get; }

    internal bool? WasCritical { get; }

    internal bool IsTryAdd { get; }
}
