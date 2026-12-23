using System;

namespace Squirix.Server.Node.Services;

/// <summary>Only a pre-decision export may report insufficient reserved spill space.</summary>
internal sealed class RangeExportLimitException : Exception
{
    internal RangeExportLimitException()
        : base("The frozen range image exceeds its reserved spill space.")
    {
    }

    internal RangeExportLimitException(string message)
        : base(message)
    {
    }

    internal RangeExportLimitException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
