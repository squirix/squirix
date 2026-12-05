using System;
using Squirix.Attributes;

namespace Squirix;

/// <summary>Reports the outcome of one item of a non-atomic cache batch.</summary>
/// <typeparam name="T">The individual operation result type.</typeparam>
/// <param name="Result">The point operation result when the call succeeded.</param>
/// <param name="Error">The individual failure, including an ambiguous commit outcome when reported.</param>
[Immutable]
public readonly record struct CacheBatchItemResult<T>(T? Result, Exception? Error)
{
    /// <summary>Gets a value indicating whether the operation returned a result without throwing.</summary>
    public bool Succeeded => Error == null;
}
