using System;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Core;

/// <summary>Tests for <see cref="JsonUtf8Value" /> and how entries normalize to it.</summary>
[Immutable]
public sealed class JsonUtf8ValueTests : ServerUnitTestBase
{
    private const string ObjectText = """{"id":7,"name":"n"}""";

    /// <summary>Wrapping owned bytes keeps the very array and does not copy it.</summary>
    [Test]
    public async Task OwnedBytesAreWrappedWithoutCopy()
    {
        var bytes = Encoding.UTF8.GetBytes(ObjectText);
        var value = JsonUtf8Value.FromOwned(bytes);

        _ = await Assert.That(value.Bytes.Span.Overlaps(bytes, out var offset)).IsTrue();
        _ = await Assert.That(offset).IsEqualTo(0);
    }

    /// <summary>Copying detaches the value from a buffer that is overwritten later.</summary>
    [Test]
    public async Task CopiedBytesSurviveSourceOverwrite()
    {
        var bytes = Encoding.UTF8.GetBytes(ObjectText);
        var value = JsonUtf8Value.FromCopy(bytes);

        bytes.AsSpan().Clear();

        _ = await Assert.That(Encoding.UTF8.GetString(value.Bytes.Span)).IsEqualTo(ObjectText);
    }

    /// <summary>Normalizing an object, array or number element copies its text into a value, and the copy does not follow the document.</summary>
    /// <param name="text">The JSON text of the element.</param>
    [Test]
    [Arguments(ObjectText)]
    [Arguments("[1,2,3]")]
    [Arguments("12345678901234567890")]
    public async Task StructuredElementNormalizesToValue(string text)
    {
        var element = JsonElement.Parse(text);

        var normalized = NodeCacheEntry<object?>.NormalizeValue(element);

        var value = (await Assert.That(normalized).IsTypeOf<JsonUtf8Value>())!;
        _ = await Assert.That(Encoding.UTF8.GetString(value.Bytes.Span)).IsEqualTo(text);
    }

    /// <summary>Normalizing a scalar element gives the primitive it holds.</summary>
    [Test]
    public async Task ScalarElementNormalizesToPrimitive()
    {
        _ = await Assert.That(NodeCacheEntry<object?>.NormalizeValue(JsonElement.Parse("\"s\""))).IsEqualTo("s");
        _ = await Assert.That(NodeCacheEntry<object?>.NormalizeValue(JsonElement.Parse("true")) is true).IsTrue();
        _ = await Assert.That(NodeCacheEntry<object?>.NormalizeValue(JsonElement.Parse("false")) is false).IsTrue();
        _ = await Assert.That(NodeCacheEntry<object?>.NormalizeValue(JsonElement.Parse("null"))).IsNull();
        _ = await Assert.That(NodeCacheEntry<object?>.NormalizeValue(default(JsonElement))).IsNull();
    }

    /// <summary>A value that is already JSON bytes normalizes to itself, never to a copy.</summary>
    [Test]
    public async Task ValueNormalizesToItself()
    {
        var value = JsonValueKit.Create(ObjectText);

        _ = await Assert.That(NodeCacheEntry<object?>.NormalizeValue(value)).IsSameReferenceAs(value);
    }

    /// <summary>A serializer output is wrapped as the very array it produced, never as a copy.</summary>
    [Test]
    public async Task SerializedBytesAreWrappedWithoutCopy()
    {
        var bytes = Encoding.UTF8.GetBytes(ObjectText);

        var value = JsonUtf8Value.FromSerialized(bytes);

        _ = await Assert.That(value.Bytes.Span.Overlaps(bytes, out var offset)).IsTrue();
        _ = await Assert.That(offset).IsEqualTo(0);
    }

    /// <summary>An element parsed with comments and trailing commas keeps its raw text, which the server does not rewrite.</summary>
    [Test]
    public async Task LenientElementKeepsItsRawText()
    {
        var element = JsonElement.Parse("""{"a":1, /* note */ "b":[1,2,],}""", new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });

        var normalized = NodeCacheEntry<object?>.NormalizeValue(element);

        var value = (await Assert.That(normalized).IsTypeOf<JsonUtf8Value>())!;
        _ = await Assert.That(Encoding.UTF8.GetString(value.Bytes.Span)).IsEqualTo(element.GetRawText());
    }

    /// <summary>An element nested deeper than a JSON reader accepts by default is kept without a server-side depth check.</summary>
    [Test]
    public async Task DeepElementIsKept()
    {
        var text = new string('[', 70) + new string(']', 70);
        var element = JsonElement.Parse(text, new JsonDocumentOptions { MaxDepth = 100 });

        var normalized = NodeCacheEntry<object?>.NormalizeValue(element);

        var value = (await Assert.That(normalized).IsTypeOf<JsonUtf8Value>())!;
        _ = await Assert.That(Encoding.UTF8.GetString(value.Bytes.Span)).IsEqualTo(text);
    }
}
