using System.Text.Json.Serialization;

namespace Squirix.Clustering;

public sealed partial class OperationResult
{
    [JsonConstructor]
    internal OperationResult()
    {
    }
}
