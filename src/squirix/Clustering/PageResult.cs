using System.Text.Json.Serialization;

namespace Squirix.Clustering;

#pragma warning disable ZA0901 // RangesResult inherits the closed generic page.
public partial class PageResult<T>
#pragma warning restore ZA0901
{
    [JsonConstructor]
    internal PageResult()
    {
    }
}
