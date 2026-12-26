using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Core;

/// <summary>Tests for value normalization on <see cref="NodeCacheEntry{T}" />.</summary>
[Immutable]
public sealed class NodeCacheEntryTests : ServerUnitTestBase
{
    /// <summary>Checks that conditional and inherited versions remain independent.</summary>
    /// <param name="expectedFirst">Whether the condition is assigned before the inherited version.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task KeepsIndependentVersions(bool expectedFirst)
    {
        var origin = new ReplicaEntryOrigin(Guid.NewGuid(), 10);
        var inherited = new ReplicaEntryVersion(new ReplicaEntryOrigin(Guid.NewGuid(), 7));
        var expected = new ReplicaEntryVersion(new ReplicaEntryOrigin(Guid.NewGuid(), 9));
        var tags = new Dictionary<string, string>(StringComparer.Ordinal) { ["tenant"] = "north" }.ToFrozenDictionary(StringComparer.Ordinal);
        var entry = expectedFirst
            ? new NodeCacheEntry<string>("v", tags: tags) { ExpectedVersion = expected, InheritedVersion = inherited, ReplicaOrigin = origin }
            : new NodeCacheEntry<string>("v", tags: tags) { ReplicaOrigin = origin, InheritedVersion = inherited, ExpectedVersion = expected };

        _ = await Assert.That(entry.ExpectedVersion).IsEqualTo(expected);
        _ = await Assert.That(entry.ReplicaOrigin).IsEqualTo(origin);
        _ = await Assert.That(entry.CurrentVersion).IsEqualTo(inherited.Origin);
        _ = await Assert.That(entry.Tags!["tenant"]).IsEqualTo("north");
    }

    /// <summary>
    /// <see cref="NodeCacheEntry{T}.Normalize" /> keeps directly encodable values unchanged and
    /// serializes arbitrary objects to a <see cref="JsonUtf8Value" />.
    /// </summary>
    [Test]
    public async Task NormalizePreservesData()
    {
        _ = await Assert.That(new NodeCacheEntry<object?>(null).Normalize()).IsNull();
        var normalizedBool = new NodeCacheEntry<object?>(true).Normalize();
        _ = await Assert.That(normalizedBool).IsTypeOf<bool>();
        _ = await Assert.That(normalizedBool is true).IsTrue();
        _ = await Assert.That(new NodeCacheEntry<object?>("x").Normalize()).IsEqualTo("x");
        byte[] bytes = [1, 2];
        _ = await Assert.That(new NodeCacheEntry<object?>(bytes).Normalize()).IsSameReferenceAs(bytes);
        const sbyte tiny = 3;
        _ = await Assert.That(new NodeCacheEntry<object?>(tiny).Normalize()).IsEqualTo(tiny);
        _ = await Assert.That(new NodeCacheEntry<object?>(4m).Normalize()).IsEqualTo(4m);

        var normalized = new NodeCacheEntry<object?>(new IdPayload { Id = 1 }).Normalize();
        var json = (await Assert.That(normalized).IsTypeOf<JsonUtf8Value>())!;
        using var document = JsonDocument.Parse(json.Bytes);
        var element = document.RootElement;
        _ = await Assert.That(element.TryGetProperty("Id", out var id) || element.TryGetProperty("id", out id)).IsTrue();
        _ = await Assert.That(id.GetInt32()).IsEqualTo(1);
    }

    /// <summary>
    /// <see cref="NodeCacheEntry{T}.Normalize" /> serializes the runtime type, not the declared entry type,
    /// so derived properties on a base/interface-declared entry survive normalization.
    /// </summary>
    [Test]
    public async Task NormalizeSerializesDerivedValueType()
    {
        var entry = new NodeCacheEntry<IValueContract>(new DerivedValue { DerivedField = "survives" });
        var normalized = entry.Normalize();
        var json = (await Assert.That(normalized).IsTypeOf<JsonUtf8Value>())!;
        using var document = JsonDocument.Parse(json.Bytes);
        var element = document.RootElement;
        _ = await Assert.That(element.TryGetProperty("DerivedField", out var field) || element.TryGetProperty("derivedField", out field)).IsTrue();
        _ = await Assert.That(field.GetString()).IsEqualTo("survives");
    }
}
