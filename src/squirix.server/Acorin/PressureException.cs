using System;

namespace Squirix.Server.Acorin;

/// <summary>Signals that Acorin admission rejected an operation under critical memory pressure.</summary>
internal sealed class PressureException : Exception
{
    internal const string StableDetail = "The cache rejected this operation because estimated cache memory usage is critical.";

    internal PressureException()
        : base(StableDetail)
    {
    }

    internal PressureException(string message)
        : base(message)
    {
    }

    internal PressureException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    internal PressureException(string message, long? backingWriteLimit)
        : this(message)
    {
        BackingWriteLimit = backingWriteLimit;
    }

    internal PressureException(bool wasCritical, bool isTryAdd)
        : this()
    {
        WasCritical = wasCritical;
        IsTryAdd = isTryAdd;
    }

    internal long? BackingWriteLimit { get; }

    internal bool? WasCritical { get; }

    internal bool IsTryAdd { get; }
}
