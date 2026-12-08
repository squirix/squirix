using System.Text;
using System.Text.Json;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Serialization.Wire;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Benchmarks;

/// <summary>Cost of accepting and returning user values on the wire.</summary>
[MemoryDiagnoser]
[ShortRunJob]
public class CacheValueWireBenchmarks
{
    private const string ObjectText = """{"id":42,"name":"benchmark","tags":["alpha","beta","gamma"],"nested":{"enabled":true,"weight":1.25,"note":"some text"}}""";
    private JsonDocument _document = JsonDocument.Parse("{}");
    private JsonElement _element;
    private CacheValue _integer = new();

    private CacheValue _json = new();
    private StoredValue _stored;
    private CacheValue _text = new();

    /// <summary>Releases the benchmark document.</summary>
    [GlobalCleanup]
    public void Cleanup() => _document.Dispose();

    /// <summary>Maps a JSON element into a wire value.</summary>
    /// <returns>The payload length of the wire value.</returns>
    [Benchmark]
    public int MapElementToWire() => ServerWireMapping.CacheValueToWire(_element).JsonUtf8.Length;

    /// <summary>Reads a native integer as a different numeric type through JSON text.</summary>
    /// <returns>The decoded decimal.</returns>
    [Benchmark]
    public decimal MapIntegerAsDecimal() => ServerWireMapping.MapCacheValue<decimal>(_integer);

    /// <summary>Returns a stored JSON value as a wire value.</summary>
    /// <returns>The payload length of the wire value.</returns>
    [Benchmark]
    public int MapJsonToWire() => ServerWireMapping.CacheValueToWire(_stored).JsonUtf8.Length;

    /// <summary>Maps an incoming opaque JSON wire value into the stored representation.</summary>
    /// <returns>The payload length of the mapped value.</returns>
    [Benchmark(Baseline = true)]
    public int MapStoredJson() => ServerWireMapping.MapCacheValue<StoredValue>(_json).Memory.Length;

    /// <summary>Reads a native string as a JSON element through JSON text.</summary>
    /// <returns>The decoded element.</returns>
    [Benchmark]
    public JsonElement MapTextAsElement() => ServerWireMapping.MapCacheValue<JsonElement>(_text);

    /// <summary>Creates the wire values and the element.</summary>
    [GlobalSetup]
    public void Setup()
    {
        ServerSerializerMetadata.RegisterContext(SquirixServerHostingJsonContext.Default);
        _document = JsonDocument.Parse(ObjectText);
        _element = _document.RootElement;
        _json = new CacheValue { JsonUtf8 = Encoding.UTF8.GetBytes(ObjectText) };
        _integer = new CacheValue { Int64Value = 9_007_199_254_740_993L };
        _text = new CacheValue { StringValue = "benchmark" };
        _stored = StoredValue.FromJson(Encoding.UTF8.GetBytes(ObjectText));
    }
}
