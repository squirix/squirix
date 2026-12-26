using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Tests that the hash locator agrees with an independent XXH3 range model.</summary>
[Immutable]
public sealed class RangeOwnerTests : ServerUnitTestBase
{
    private const int LongKeyLength = 1024;

    /// <summary>Concurrent keys and namespaces keep matching independently calculated owners.</summary>
    [Test]
    public Task ConcurrentLookupsMatchIndependentRanges()
    {
        string[] nodes = ["n1", "n2", "n3"];
        var locator = new FixtureRangeLocator(nodes);
        var reference = new ReferenceRanges(nodes);
        var keys = SampleKeys();
        var expected = new string[keys.Count];
        for (var i = 0; i < keys.Count; i++)
            expected[i] = reference.OwnerOf(keys[i].Key);

        var tasks = new Task[8];
        for (var worker = 0; worker < tasks.Length; worker++)
        {
            tasks[worker] = Task.Factory.StartNew(
                static state =>
                {
                    var input = state as Tuple<FixtureRangeLocator, List<(string CacheName, string Key)>, string[], int>;
                    var (sharedLocator, sharedKeys, owners, offset) = ThrowHelper.Required(input, "Lookup state is required.");
                    for (var i = 0; i < sharedKeys.Count * 4; i++)
                    {
                        var index = (i + offset) % sharedKeys.Count;
                        var (cacheName, key) = sharedKeys[index];
                        for (var repeat = 0; repeat < 3; repeat++)
                        {
                            if (!string.Equals(sharedLocator.GetOwner(cacheName, key), owners[index], StringComparison.Ordinal))
                                throw new InvalidOperationException("Concurrent ownership lookup returned another key's owner.");
                        }
                    }
                },
                Tuple.Create(locator, keys, expected, worker),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
        }

        return Task.WhenAll(tasks);
    }

    /// <summary>Equal strings with different identities still resolve through the normal lookup.</summary>
    [Test]
    public async Task EqualStringsKeepTheirOwners()
    {
        string[] nodes = ["n1", "n2", "n3"];
        var locator = new FixtureRangeLocator(nodes);
        var reference = new ReferenceRanges(nodes);
        foreach (var (cacheName, key) in SampleKeys())
        {
            var expected = reference.OwnerOf(key);
            _ = await Assert.That(locator.GetOwner(cacheName, key)).IsEqualTo(expected);
            _ = await Assert.That(locator.GetOwner(new string(cacheName.AsSpan()), new string(key.AsSpan()))).IsEqualTo(expected);
        }
    }

    /// <summary>Alternating cache names and keys always match an independent XXH3 range model.</summary>
    [Test]
    public async Task InterleavedLookupsMatchIndependentRanges()
    {
        string[] nodes = ["n1", "n2", "n3"];
        var locator = new FixtureRangeLocator(nodes);
        var reference = new ReferenceRanges(nodes);
        _ = NodeExceptionAssert.For<ArgumentException>().Throws(locator, static input => _ = input.GetOwner("cache", string.Empty));
        var keys = SampleKeys();
        for (var i = 0; i < keys.Count * 2; i++)
        {
            var (cacheName, key) = keys[i % keys.Count];
            _ = await Assert.That(locator.GetOwner(cacheName, key)).IsEqualTo(reference.OwnerOf(key));
        }
    }

    /// <summary>Lookup reuse cannot carry an owner from another partition instance.</summary>
    [Test]
    public async Task InterleavedPartitionsKeepTheirOwners()
    {
        var first = new FixtureRangeLocator(["first"]);
        var second = new FixtureRangeLocator(["second"]);
        for (var i = 0; i < 10; i++)
        {
            var firstOwner = first.GetOwner("cache", "key");
            var secondOwner = second.GetOwner("cache", "key");
            var firstAgain = first.GetOwner("cache", "key");
            _ = await Assert.That(firstOwner).IsEqualTo("first");
            _ = await Assert.That(secondOwner).IsEqualTo("second");
            _ = await Assert.That(firstAgain).IsEqualTo("first");
        }
    }

    /// <summary>The same key under another cache name matches the independent range model.</summary>
    [Test]
    public async Task OtherCacheNameMatchesIndependentRanges()
    {
        string[] nodes = ["n1", "n2", "n3", "n4"];
        var locator = new FixtureRangeLocator(nodes);
        var reference = new ReferenceRanges(nodes);
        for (var i = 0; i < 200; i++)
        {
            var key = "key-" + i.ToString(CultureInfo.InvariantCulture);
            _ = await Assert.That(locator.GetOwner("cache-a", key)).IsEqualTo(reference.OwnerOf(key));
            _ = await Assert.That(locator.GetOwner("cache-b", key)).IsEqualTo(reference.OwnerOf(key));
        }
    }

    /// <summary>Repeated lookups of the same key return a stable owner.</summary>
    [Test]
    public async Task RepeatedLookupsMatchIndependentRanges()
    {
        string[] nodes = ["n1", "n2", "n3"];
        var locator = new FixtureRangeLocator(nodes);
        var reference = new ReferenceRanges(nodes);
        var keys = SampleKeys();
        for (var i = 0; i < keys.Count; i++)
        {
            var (cacheName, key) = keys[i];
            var expected = reference.OwnerOf(key);
            for (var repeat = 0; repeat < 3; repeat++)
                _ = await Assert.That(locator.GetOwner(cacheName, key)).IsEqualTo(expected);
        }
    }

    private static List<(string CacheName, string Key)> SampleKeys()
    {
        var keys = new List<(string CacheName, string Key)>
        {
            ("cache", "a"),
            ("cache", "prefix{account}suffix"),
            ("other", "{account}"),
            ("cache", "{}{account}"),
            ("cache", "k\u00e9y-\u4e2d\u6587-\ud83d\ude80"),
            ("\u00e7ache", "key"),
            ("cache", new string('x', LongKeyLength)),
            ("cache", new string('\u4e2d', LongKeyLength)),
        };
        for (var i = 0; i < 100; i++)
            keys.Add(("cache" + (i % 3).ToString(CultureInfo.InvariantCulture), "key-" + i.ToString(CultureInfo.InvariantCulture)));

        return keys;
    }

    /// <summary>
    /// Independent System.IO.Hashing.XxHash3 vectors. Each digit is floor(hash * owners / 2^64)
    /// for SampleKeys in order, extending the numbered keys through key-199 for four owners.
    /// </summary>
    private sealed class ReferenceRanges
    {
        private readonly FrozenDictionary<string, string> _owners;

        internal ReferenceRanges(string[] nodes)
        {
            var expected = nodes.Length switch
            {
                3 => "202202211012222201011012201210111100120121022010111021202111010211100211201101110120110002122210112220010202",
                4 => "303302322012233301011123202310122100131232023110112032303112021321200211311211210120220002123210213330020313" +
                     "2113130220103000302322321321110113322200023300202321133122023201233302302310230120301111223032212321",
                _ => throw new ArgumentOutOfRangeException(nameof(nodes)),
            };
            var owners = new Dictionary<string, string>(StringComparer.Ordinal);
            var keys = SampleKeys();
            for (var i = keys.Count; i < expected.Length; i++)
                keys.Add(("cache", "key-" + (i - 8).ToString(CultureInfo.InvariantCulture)));
            for (var i = 0; i < keys.Count; i++)
                owners.Add(keys[i].Key, nodes[expected[i] - '0']);

            _owners = owners.ToFrozenDictionary(StringComparer.Ordinal);
        }

        internal string OwnerOf(string key) => _owners[key];
    }
}
