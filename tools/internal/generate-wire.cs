#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;

string[] cache =
[
    "CacheEntryWire ?CacheValue:Value ?Timestamp:ExpiresUtc ?Duration:Expiration",
    "CacheValue |Null:NullValue |String:StringValue |Int64:Int64Value |Double:DoubleValue |Bool:BoolValue |Bytes:JsonUtf8 |Bytes:BinaryValue",
    "SetEntryAsyncRequest String:CacheName String:Key ?CacheEntryWire:Entry ?OperationId:OperationId",
    "SetAsyncResponse",
    "GetEntryAsyncRequest String:CacheName String:Key",
    "GetEntryAsyncResponse Bool:Found ?CacheEntryWire:Entry ?Duration:Remaining ?Bytes:EntryVersion",
    "GetValueAsyncRequest String:CacheName String:Key",
    "RemoveAsyncRequest String:CacheName String:Key ?OperationId:OperationId",
    "RemoveAsyncResponse Bool:Removed",
    "TryAddEntryAsyncRequest String:CacheName String:Key ?CacheEntryWire:Entry ?OperationId:OperationId",
    "TryAddAsyncResponse Bool:Added",
    "TouchAsyncRequest String:CacheName String:Key ?Duration:Expiration ?OperationId:OperationId",
    "TouchAsyncResponse Bool:Found",
    "RemoveExpirationAsyncRequest String:CacheName String:Key ?OperationId:OperationId",
    "RemoveExpirationAsyncResponse Bool:Found",
    "UpdateAsyncRequest String:CacheName String:Key ?CacheEntryWire:Entry ?OperationId:OperationId ?Bytes:ExpectedVersion",
    "UpdateAsyncResponse Bool:Updated",
    "GetExpirationAsyncRequest String:CacheName String:Key",
    "GetExpirationAsyncResponse Bool:Found Bool:HasExpiration ?Duration:Remaining",
    "GetOrAddAsyncRequest String:CacheName String:Key ?CacheEntryWire:Entry ?OperationId:OperationId",
    "GetOrAddAsyncResponse Bool:Added ?CacheValue:Value Bool:Found",
    "SetDistributedAsyncRequest String:CacheName String:Key ?Int64:ExpiresAtUnixMs ?Int64:SlidingTicks ?OperationId:OperationId ?Int64:TtlTicks TailBytes:Value",
    "GetDistributedAsyncRequest String:CacheName String:Key ?OperationId:OperationId",
    "BinaryCallError String:Detail *Trailer:Trailers",
    "RefreshDistributedAsyncRequest String:CacheName String:Key ?OperationId:OperationId",
    "RefreshDistributedAsyncResponse",
    "Trailer String:Key |String:Text |Bytes:Binary",
    "ClusterTopologyRequest UInt32:Version",
    "ClusterTopologyResponse UInt32:Version String:ClusterId UInt64:Revision *ClusterTopologyNode:Nodes *ClusterTopologyGroup:Groups *ClusterTopologyRange:Ranges UInt64:MapRevision *String:Retired *ClusterTopologyOverlay:Overlays",
    "ClusterTopologyNode String:NodeId String:NativeAddress String:RespAddress String:PeerAddress String:Incarnation",
    "ClusterTopologyGroup String:GroupId String:LeaderNodeId UInt64:LeaderTerm *ClusterTopologyVoter:Voters UInt64:Configuration",
    "ClusterTopologyVoter String:NodeId",
    "ClusterTopologyRange UInt32:FirstSlot UInt32:EndSlot String:GroupId UInt64:Epoch String:RangeId Bytes:Start Bytes:End",
    "ClusterTopologyOverlay String:Parent String:Target String:Attempt UInt64:ThroughHash",
    "ClusterScanRequest String:CacheName String:ClusterId String:GroupId UInt64:Revision String:AfterKey UInt32:Limit",
    "ClusterScanResponse UInt64:Revision Bool:More String:AfterKey *String:Keys",
    "AtomicRemoveRequest String:CacheName *String:Keys ?OperationId:OperationId",
    "AtomicRemoveResponse UInt32:Removed",
    "AdministrationRequest UInt32:Version UInt32:Method Bytes:Payload",
    "AdministrationResponse UInt32:Version Bytes:Payload",
];
string[] replication =
[
    "AppendReplicaEntriesResponse UInt64:Term UInt64:LastLogIndex Bool:Success String:RefusalCode Bool:MemoryPressure UInt64:ObservedUtcTicks Bool:CampaignDeferred",
    "GetReplicaStatusRequest ?EnvelopeHeader:Header",
    "GetReplicaStatusResponse UInt64:Term String:Role UInt64:LastLogIndex UInt64:CommitIndex String:Readiness Bytes:TopologyFingerprint UInt64:ConfigurationGeneration String:RefusalCode UInt64:LastLogTerm UInt64:AppliedIndex String:MemberState OptionalTrailingBytes:CommittedVoting",
    "OfferReplicaBootstrapRequest ?EnvelopeHeader:Header",
    "OfferReplicaBootstrapResponse Bool:Accepted String:MemberState String:RefusalCode",
    "TransferReplicaStateRequest ?EnvelopeHeader:Header OperationId:TransferId UInt32:Sequence |ReplicaTransferBegin:Begin |ReplicaTransferSnapshot:Snapshot |ReplicaTransferWipe:Wipe |ReplicaTransferEntries:Entries |ReplicaTransferEnd:End |ReplicaTransferAbort:Abort",
    "ReplicaTransferBegin UInt64:Index UInt64:IndexTerm UInt32:SnapshotBytes UInt32:SnapshotChecksum Bool:CeilingChecked ?Bytes:EffectiveVoting",
    "ReplicaTransferSnapshot UInt64:Offset Bytes:Chunk",
    "ReplicaTransferWipe",
    "ReplicaTransferEnd UInt64:EntryCount UInt32:EntriesCrc32C",
    "ReplicaTransferAbort",
    "TransferReplicaStateResponse UInt64:Term Bool:Success String:RefusalCode Bool:More",
    "ReplicaVoteRequest ?EnvelopeHeader:Header UInt64:LastLogIndex UInt64:LastLogTerm ?Bytes:TransferIntent OptionalTrailingBytes:EffectiveVoting",
    "ReplicaVoteResponse UInt64:Term Bool:Granted String:RefusalCode",
];
string[] cacheValueMembers =
[
    "    private static partial object? ReadTextPayload(ref WireReader reader, bool tail);",
    string.Empty,
    "    internal byte[]? EncodedText => KindCase == KindOneofCase.StringValue && _bits == WireByteRange.OwnedArray ? _reference as byte[] : null;",
    "    internal static CacheValue FromText(byte[] bytes) => new() { KindCase = KindOneofCase.StringValue, _reference = bytes, _bits = WireByteRange.OwnedArray };",
    string.Empty,
    "    internal ReadOnlyMemory<byte>? EncodedTextMemory",
    "    {",
    "        get",
    "        {",
    "            if (KindCase != KindOneofCase.StringValue || _reference is string)",
    "                return null;",
    "            return WireByteRange.View(_reference, _bits);",
    "        }",
    "    }",
    string.Empty,
    "    internal static CacheValue FromTextSlice(ReadOnlyMemory<byte> bytes)",
    "    {",
    "        var value = new CacheValue { KindCase = KindOneofCase.StringValue };",
    "        WireByteRange.Store(bytes, out value._reference, out value._bits);",
    "        return value;",
    "    }",
    string.Empty,
    "    internal static CacheValue FromOwnedBinary(byte[] payload) => new() { KindCase = KindOneofCase.BinaryValue, _bits = WireByteRange.OwnedArray, _reference = payload };",
    string.Empty,
    "    // Owned bytes can be shared with an immutable consumer while this value is still available for forwarding.",
    "    internal byte[]? OwnedBinaryValue => KindCase == KindOneofCase.BinaryValue && _bits == WireByteRange.OwnedArray ? _reference as byte[] : null;",
    string.Empty,
    "    internal byte[] TakeBinaryValue()",
    "    {",
    "        if (OwnedBinaryValue is not { } owned)",
    "            return BinaryValue.ToArray();",
    "        _reference = null;",
    "        _bits = 0;",
    "        return owned;",
    "    }",
];
var toolDirectory = AppContext.GetData("EntryPointFileDirectoryPath") as string;
var root = toolDirectory == null ? Environment.CurrentDirectory : Path.GetFullPath(Path.Join(toolDirectory, "..", ".."));
if (args.Length == 2 && string.Equals(args[0], "--repo", StringComparison.Ordinal))
{
    root = Path.GetFullPath(args[1]);
}
else if (args.Length != 0)
{
    await Console.Error.WriteLineAsync("Expected an optional --repo directory.".AsMemory(), CancellationToken.None).ConfigureAwait(false);
    return 2;
}

await GenerateAsync(
    cache,
    "Squirix.Networking.Scurry",
    Path.Join(root, "src/shared/Squirix/Networking/Scurry/CacheMessages.g.cs"),
    true,
    false,
    cacheValueMembers).ConfigureAwait(false);
await GenerateAsync(
    replication,
    "Squirix.Server.Adapters.Wire.Replication",
    Path.Join(root, "src/squirix.server/Adapters/Wire/Replication/ReplicaMessages.g.cs"),
    false,
    true,
    cacheValueMembers).ConfigureAwait(false);
return 0;

static Task GenerateAsync(string[] schema, string messageNamespace, string path, bool cache, bool needsScurryImport, string[] cacheValueMembers)
{
    var models = new Dictionary<string, (string Kind, string Name)[]>(StringComparer.Ordinal);
    var nested = new HashSet<string>(StringComparer.Ordinal);
    foreach (var line in schema)
    {
        var tokens = line.Split(' ');
        var fields = new (string Kind, string Name)[tokens.Length - 1];
        for (var i = 1; i < tokens.Length; i++)
        {
            var colon = tokens[i].IndexOf(':', StringComparison.Ordinal);
            var kind = tokens[i][..colon];
            fields[i - 1] = (kind, tokens[i][(colon + 1)..]);
            _ = nested.Add(BareKind(kind));
        }

        models.Add(tokens[0], fields);
    }

    var output = new List<string>
    {
        "// <auto-generated />",
        "#nullable enable",
        "using System;",
        "using System.Collections.Generic;",
        "using System.IO;",
    };
    if (needsScurryImport)
        output.Add("using Squirix.Networking.Scurry;");

    output.Add(string.Empty);
    output.Add($"namespace {messageNamespace};");
    output.Add(string.Empty);
    if (cache)
    {
        output.AddRange(["internal enum NullValue : byte { NullValue }", string.Empty, "internal enum BinaryOperation", "{"]);
        string[] operations = [
            "Unspecified", "SetEntry", "GetEntry", "GetValue", "Remove", "TryAddEntry", "Touch", "RemoveExpiration", "Update",
            "GetExpiration", "GetOrAdd", "SetDistributed", "GetDistributed", "RefreshDistributed", "ClusterTopology", "ClusterCall", "ClusterScan", "AtomicRemove", "ClusterRead", "ClusterCommand", "ClusterEvents",
        ];
        for (var i = 0; i < operations.Length; i++)
            output.Add(string.Create(CultureInfo.InvariantCulture, $"    {operations[i]} = {i},"));

        output.AddRange([
            "}", string.Empty, "internal abstract class CacheMutationRequest : WireMessage", "{",
            "    internal string OperationId { get; set; } = string.Empty;", "}", string.Empty,
        ]);
    }

    foreach (var (name, fields) in models)
    {
        if (string.Equals(name, "Trailer", StringComparison.Ordinal))
            continue;

        var emptyResponse = cache && name.EndsWith("AsyncResponse", StringComparison.Ordinal) && !nested.Contains(name);
        for (var i = 0; i < fields.Length; i++)
        {
            var kind = fields[i].Kind;
            if (string.Equals(BareKind(kind), "OptionalTrailingBytes", StringComparison.Ordinal) &&
                (!string.Equals(kind, "OptionalTrailingBytes", StringComparison.Ordinal) || nested.Contains(name) || i != fields.Length - 1))
                throw new InvalidDataException($"Optional trailing bytes must be the last field of a top-level message: {name}.");

            if (string.Equals(BareKind(kind), "TailBytes", StringComparison.Ordinal)
                && (!string.Equals(kind, "TailBytes", StringComparison.Ordinal) || nested.Contains(name) || i != fields.Length - 1))
                throw new InvalidDataException("Tail bytes must be the final field of a top-level frame.");

            emptyResponse &= string.Equals(kind, "Bool", StringComparison.Ordinal) || IsBytes(kind) || kind.StartsWith('?');
        }

        var status = string.Equals(name, "BinaryCallError", StringComparison.Ordinal) && !nested.Contains(name);
        output.AddRange(Render(name, fields, models, emptyResponse, status, cacheValueMembers));
        output.Add(string.Empty);
    }

    return File.WriteAllTextAsync(path, string.Join('\n', output), CancellationToken.None);
}

static List<string> Render(
    string name,
    (string Kind, string Name)[] fields,
    Dictionary<string, (string Kind, string Name)[]> models,
    bool emptyResponse,
    bool status,
    string[] cacheValueMembers)
{
    var inline = string.Equals(name, "CacheEntryWire", StringComparison.Ordinal);
    var cacheValue = string.Equals(name, "CacheValue", StringComparison.Ordinal);
    var mutation = false;
    var regular = new List<(string Kind, string Name)>();
    var variants = new List<(string Kind, string Name)>();
    foreach (var (kind, field) in fields)
    {
        if (kind.StartsWith('|'))
            variants.Add((kind[1..], field));
        else
            regular.Add((kind, field));

        mutation |= string.Equals(kind, "?OperationId", StringComparison.Ordinal);
    }

    var baseType = mutation ? "CacheMutationRequest" : "WireMessage";
    var parser = inline ? "WireBodyParser" : "WireParser";
    var declaration = (inline, cacheValue) switch
    {
        (true, _) => $"internal readonly record struct {name} : IWireBody",
        (false, true) => $"internal sealed partial class {name} : {baseType}",
        _ => $"internal sealed class {name} : {baseType}",
    };
    var lines = new List<string>
    {
        declaration,
        "{",
        $"    internal static {parser}<{name}> Parser {{ get; }} = new(Read);",
    };
    if (emptyResponse && fields.Length == 0)
    {
        lines.AddRange([
            $"    internal static {name} Instance {{ get; }} = new();",
            $"    internal static {name} Read(ref WireReader reader) => Instance;",
            "    internal override void Encode(ref WireWriter writer) { }",
            "}",
        ]);
        return lines;
    }

    if (emptyResponse && fields.Length == 1 && string.Equals(fields[0].Kind, "Bool", StringComparison.Ordinal))
    {
        var field = fields[0].Name;
        lines.AddRange([
            $"    private static readonly {name} False = new();",
            $"    private static readonly {name} True = new() {{ {field} = true }};",
            $"    internal bool {field} {{ get; init; }}",
            $"    internal static {name} FromResult(bool result) => result ? True : False;",
            $"    internal static {name} Read(ref WireReader reader) => FromResult(reader.Remaining != 0 && reader.Flags(1) != 0);",
            string.Empty,
            "    internal override void Encode(ref WireWriter writer)",
            "    {",
            $"        if ({field})",
            "            writer.Byte(1);",
            "    }",
            "}",
        ]);
        return lines;
    }

    var flags = new Dictionary<string, (string Condition, int Bit)>(StringComparer.Ordinal);
    if (inline)
        lines.Add("    private readonly byte _presence;");

    foreach (var (encodedKind, field) in CollectionsMarshal.AsSpan(regular))
    {
        var optional = encodedKind.StartsWith('?');
        var kind = BareKind(encodedKind);
        if (optional || string.Equals(kind, "Bool", StringComparison.Ordinal))
        {
            var bit = 1 << flags.Count;
            var condition = encodedKind switch
            {
                "?OperationId" => "operationId.Length != 0",
                "?Int64" => $"Has{field}",
                "?Timestamp" or "?Duration" when inline => $"(_presence & {bit}) != 0",
                _ => optional ? $"{field} != null" : field,
            };
            flags.Add(field, (condition, bit));
        }

        AddField(lines, kind, encodedKind, field, inline, flags.GetValueOrDefault(field).Bit);
    }

    if (flags.Count > 8)
        throw new InvalidDataException($"The message {name} has more than eight presence flags.");

    var union = name switch
    {
        "CacheValue" => "Kind",
        "Trailer" => "Value",
        "TransferReplicaStateRequest" => "Step",
        _ => string.Empty,
    };
    var tag = union + "Case";
    var enumName = union + "OneofCase";
    if (variants.Count > 0)
        AddUnion(lines, variants, cacheValue, string.Equals(union, "Step", StringComparison.Ordinal), tag, enumName);

    if (cacheValue)
        lines.AddRange(cacheValueMembers);

    var shape = (inline, mutation, emptyResponse, status);
    AddEncoder(lines, regular, variants, flags, name, shape, (tag, enumName));
    AddDecoder(lines, regular, variants, flags, name, shape, enumName);
    if (status && models.TryGetValue("Trailer", out var trailer))
    {
        lines.AddRange([string.Empty, "    internal static class Types", "    {"]);
        var inner = Render("Trailer", trailer, models, false, false, cacheValueMembers);
        foreach (var line in CollectionsMarshal.AsSpan(inner))
            lines.Add(line.Length == 0 ? line : "        " + line);

        lines.Add("    }");
    }

    lines.Add("}");
    return lines;
}

static void AddField(List<string> lines, string kind, string encodedKind, string name, bool inline, int bit)
{
    var optional = encodedKind.StartsWith('?');
    var type = Declaration(kind);
    if (string.Equals(encodedKind, "?OperationId", StringComparison.Ordinal))
        return;

    var backing = Backing(name);
    if (inline && IsOptionalTime(encodedKind))
    {
        lines.AddRange([
            $"    private readonly {type} {backing};",
            $"    internal {type}? {name}",
            "    {",
            $"        get => (_presence & {bit}) != 0 ? {backing} : null;",
            "        init",
            "        {",
            $"            {backing} = value.GetValueOrDefault();",
            $"            _presence = value.HasValue ? (byte)(_presence | {bit}) : (byte)(_presence & ~{bit});",
            "        }",
            "    }",
        ]);
        return;
    }

    if (string.Equals(encodedKind, "?Int64", StringComparison.Ordinal))
    {
        lines.AddRange([
            $"    private long? {backing};",
            $"    internal bool Has{name} => {backing}.HasValue;",
            $"    internal long {name} {{ get => {backing}.GetValueOrDefault(); set => {backing} = value; }}",
        ]);
        return;
    }

    if (encodedKind.StartsWith('*'))
    {
        lines.Add($"    internal List<{type}> {name} {{ get; }} = [];");
    }
    else
    {
        var initializer = string.Equals(kind, "String", StringComparison.Ordinal) || string.Equals(kind, "OperationId", StringComparison.Ordinal)
            ? " = string.Empty;"
            : string.Empty;
        var nullable = optional ? "?" : string.Empty;
        var setter = inline ? "init" : "set";
        lines.Add($"    internal {type}{nullable} {name} {{ get; {setter}; }}{initializer}");
    }
}

static void AddEncoder(
    List<string> lines,
    List<(string Kind, string Name)> regular,
    List<(string Kind, string Name)> variants,
    Dictionary<string, (string Condition, int Bit)> flags,
    string name,
    (bool Inline, bool Mutation, bool EmptyResponse, bool Status) shape,
    (string Tag, string EnumName) union)
{
    var (inline, mutation, emptyResponse, status) = shape;
    var (tag, enumName) = union;
    var cacheValue = string.Equals(name, "CacheValue", StringComparison.Ordinal);
    lines.Add(string.Empty);
    if (inline)
    {
        lines.AddRange([
            "    internal byte[] ToByteArray() => WireWriter.ToByteArray(this);",
            "    void IWireBody.Encode(ref WireWriter writer) => Encode(ref writer);",
        ]);
    }

    var modifier = inline ? string.Empty : "override ";
    lines.Add($"    internal {modifier}void Encode(ref WireWriter writer)");
    lines.Add("    {");
    if (status)
        lines.AddRange(["        if (Detail.Length == 0 && Trailers.Count == 0)", "            return;"]);
    if (mutation)
        lines.Add("        var operationId = writer.MutationOperationId ?? OperationId;");

    if (flags.Count > 0)
    {
        var terms = new List<string>();
        var empty = new List<string> { "flags == 0" };
        foreach (var (kind, field) in CollectionsMarshal.AsSpan(regular))
        {
            if (flags.TryGetValue(field, out var flag) && !(inline && IsOptionalTime(kind)))
                terms.Add($"({flag.Condition} ? {flag.Bit} : 0)");

            if (IsBytes(kind))
                empty.Add($"{field}.IsEmpty");
        }

        if (inline)
            terms.Add("_presence");

        var condition = string.Join(" | ", terms);
        if (emptyResponse)
            lines.AddRange([$"        var flags = (byte)({condition});", $"        if ({string.Join(" && ", empty)})", "            return;", "        writer.Byte(flags);"]);
        else
            lines.Add($"        writer.Byte((byte)({condition}));");
    }

    foreach (var (kind, field) in CollectionsMarshal.AsSpan(regular))
    {
        if (string.Equals(kind, "Bool", StringComparison.Ordinal))
            continue;

        if (kind.StartsWith('*'))
        {
            lines.AddRange([
                $"        writer.ItemCount({field}.Count);",
                $"        foreach (var item in {field})",
                "            " + Write(kind[1..], "item"),
            ]);
        }
        else if (string.Equals(kind, "OptionalTrailingBytes", StringComparison.Ordinal))
        {
            lines.AddRange([$"        if (!{field}.IsEmpty)", $"            writer.Bytes({field});"]);
        }
        else if (flags.TryGetValue(field, out var flag))
        {
            var expression = kind switch
            {
                "?Timestamp" or "?Duration" when inline => Backing(field),
                "?Timestamp" or "?Duration" => field + ".Value",
                "?CacheEntryWire" or "?Bytes" => $"{field}.GetValueOrDefault()",
                "?OperationId" => "operationId",
                _ => field,
            };
            lines.Add($"        if ({flag.Condition})");
            lines.Add("            " + Write(kind[1..], expression));
        }
        else
        {
            lines.Add("        " + Write(kind, field));
        }
    }

    if (variants.Count > 0)
    {
        lines.Add($"        writer.Byte((byte){tag});");
        if (cacheValue)
        {
            lines.AddRange([
                "        EncodePayload(ref writer, false);", "    }", string.Empty,
                "    internal void EncodePayload(ref WireWriter writer, bool tail)", "    {",
            ]);
        }

        lines.Add($"        switch ({tag})");
        lines.Add("        {");
        foreach (var (kind, field) in CollectionsMarshal.AsSpan(variants))
        {
            if (string.Equals(kind, "Null", StringComparison.Ordinal))
                continue;

            lines.Add($"            case {enumName}.{field}:");
            if (cacheValue && string.Equals(kind, "Bytes", StringComparison.Ordinal))
            {
                lines.AddRange(["                if (tail)", $"                    writer.TailBytes({field});", "                else", $"                    writer.Bytes({field});"]);
            }
            else if (cacheValue && string.Equals(kind, "String", StringComparison.Ordinal))
            {
                lines.AddRange([
                    "                if (EncodedTextMemory is { } text)", "                {",
                    "                    if (tail) writer.TailBytes(text);", "                    else writer.Bytes(text);", "                }",
                    $"                else writer.Text({field}, tail);",
                ]);
            }
            else
            {
                lines.Add("                " + Write(kind, field));
            }

            lines.Add("                break;");
        }

        lines.Add("        }");
    }

    lines.Add("    }");
}

static void AddDecoder(
    List<string> lines,
    List<(string Kind, string Name)> regular,
    List<(string Kind, string Name)> variants,
    Dictionary<string, (string Condition, int Bit)> flags,
    string name,
    (bool Inline, bool Mutation, bool EmptyResponse, bool Status) shape,
    string enumName)
{
    var (inline, _, emptyResponse, status) = shape;
    var cacheValue = string.Equals(name, "CacheValue", StringComparison.Ordinal);
    lines.Add(string.Empty);
    if (cacheValue)
    {
        lines.AddRange([
            $"    internal static {name} Read(ref WireReader reader) => ReadPayload(ref reader, ({enumName})reader.Byte(), false);",
            string.Empty,
            $"    internal static {name} ReadPayload(ref WireReader reader, {enumName} kind, bool tail)",
        ]);
    }
    else
    {
        lines.Add($"    internal static {name} Read(ref WireReader reader)");
    }

    lines.Add("    {");
    var mask = (1 << flags.Count) - 1;
    if (inline)
    {
        lines.AddRange([$"        var flags = reader.Flags({mask});", $"        return new {name}", "        {"]);
        foreach (var (kind, field) in CollectionsMarshal.AsSpan(regular))
            lines.Add($"            {field} = (flags & {flags[field].Bit}) != 0 ? {Read(kind[1..])} : null,");

        lines.AddRange(["        };", "    }"]);
        return;
    }

    lines.Add($"        var message = new {name}();");
    if ((emptyResponse && flags.Count > 0) || status)
        lines.AddRange(["        if (reader.Remaining == 0)", "            return message;"]);
    if (flags.Count > 0)
        lines.Add($"        var flags = reader.Flags({mask});");

    foreach (var (kind, field) in CollectionsMarshal.AsSpan(regular))
    {
        if (kind.StartsWith('*'))
        {
            lines.AddRange([
                $"        var count{field} = reader.ItemCount();", $"        for (var i = 0; i < count{field}; i++)",
                $"            message.{field}.Add({Read(kind[1..])});",
            ]);
        }
        else if (string.Equals(kind, "OptionalTrailingBytes", StringComparison.Ordinal))
        {
            lines.AddRange(["        if (reader.Remaining != 0)", $"            message.{field} = reader.Bytes(out _);"]);
        }
        else if (flags.TryGetValue(field, out var flag))
        {
            if (string.Equals(kind, "Bool", StringComparison.Ordinal))
                lines.Add($"        message.{field} = (flags & {flag.Bit}) != 0;");
            else
                lines.AddRange([$"        if ((flags & {flag.Bit}) != 0)", $"            message.{field} = {Read(kind[1..])};"]);
        }
        else if (string.Equals(kind, "String", StringComparison.Ordinal) && string.Equals(field, "CacheName", StringComparison.Ordinal))
        {
            lines.Add("        message.CacheName = reader.Text(cacheName: true);");
        }
        else
        {
            lines.Add($"        message.{field} = {Read(kind)};");
        }
    }

    if (variants.Count > 0)
    {
        lines.Add(cacheValue ? "        switch (kind)" : $"        switch (({enumName})reader.Byte())");
        lines.AddRange(["        {", $"            case {enumName}.None:", "                break;"]);
        foreach (var (kind, field) in CollectionsMarshal.AsSpan(variants))
        {
            lines.Add($"            case {enumName}.{field}:");
            if (cacheValue && string.Equals(field, "BinaryValue", StringComparison.Ordinal))
            {
                lines.AddRange([
                    "                var bytes = tail ? reader.TailBytes(out var owned) : reader.Bytes(out owned);",
                    "                if (owned == null)",
                    "                    message.BinaryValue = bytes;",
                    "                else",
                    "                {",
                    "                    message.KindCase = kind;",
                    "                    message._reference = owned;",
                    "                    message._bits = WireByteRange.OwnedArray;",
                    "                }",
                ]);
            }
            else if (cacheValue && string.Equals(kind, "Bytes", StringComparison.Ordinal))
            {
                lines.Add($"                message.{field} = tail ? reader.TailBytes(out _) : reader.Bytes(out _);");
            }
            else if (cacheValue && string.Equals(kind, "String", StringComparison.Ordinal))
            {
                lines.AddRange([
                    "                message.KindCase = kind;", "                message._reference = ReadTextPayload(ref reader, tail);",
                    "                message._bits = WireByteRange.OwnedArray;",
                ]);
            }
            else
            {
                lines.Add($"                message.{field} = {Read(kind)};");
            }

            lines.Add("                break;");
        }

        lines.AddRange(["            default:", "                throw new InvalidDataException(\"Unknown union discriminator.\");", "        }"]);
    }

    lines.AddRange(["        return message;", "    }"]);
}

static string Backing(string name)
{
    return $"_{char.ToLowerInvariant(name[0])}{name[1..]}";
}

static string BareKind(string kind)
{
    return kind[0] is '?' or '*' or '|' ? kind[1..] : kind;
}

static bool IsOptionalTime(string kind)
{
    return string.Equals(kind, "?Timestamp", StringComparison.Ordinal) || string.Equals(kind, "?Duration", StringComparison.Ordinal);
}

static bool IsBytes(string kind)
{
    return string.Equals(kind, "Bytes", StringComparison.Ordinal) || string.Equals(kind, "TailBytes", StringComparison.Ordinal);
}

static string Declaration(string kind)
{
    return kind switch
    {
        "Trailer" => "Types.Trailer",
        "Null" => "NullValue",
        "String" or "OperationId" => "string",
        "Bytes" or "TailBytes" or "OptionalTrailingBytes" => "ReadOnlyMemory<byte>",
        "Int64" => "long",
        "UInt32" => "uint",
        "UInt64" => "ulong",
        "Double" => "double",
        "Bool" => "bool",
        "Timestamp" => "DateTime",
        "Duration" => "TimeSpan",
        _ => kind,
    };
}

static string Read(string kind)
{
    return kind switch
    {
        "Bytes" => "reader.Bytes(out _)",
        "TailBytes" => "reader.TailBytes(out _)",
        "Null" => "NullValue.NullValue",
        _ => Codec(kind) is { } codec ? $"reader.{codec}()" : $"{Declaration(kind)}.Read(ref reader)",
    };
}

static string Write(string kind, string expression)
{
    return Codec(kind) is { } codec ? $"writer.{codec}({expression});" : $"{expression}.Encode(ref writer);";
}

static string? Codec(string kind)
{
    return kind switch
    {
        "String" => "Text",
        "Int64" => "Signed",
        "UInt64" => "Unsigned",
        "Bool" => "Boolean",
        "OperationId" or "Bytes" or "TailBytes" or "UInt32" or "Double" or "Timestamp" or "Duration" => kind,
        _ => null,
    };
}

static void AddUnion(List<string> lines, List<(string Kind, string Name)> variants, bool cacheValue, bool step, string tag, string enumName)
{
    var names = new string[variants.Count];
    for (var i = 0; i < names.Length; i++)
        names[i] = variants[i].Name;
    lines.Add($"    internal enum {enumName} : byte {{ None, {string.Join(", ", names)} }}");
    lines.Add($"    internal {enumName} {tag} {{ get; private set; }}");
    if (step)
        lines.Add("    private WireMessage? _step;");
    else if (cacheValue)
        lines.AddRange(["    private object? _reference;", "    private long _bits;"]);
    else
        lines.AddRange(["    private string? _text;", "    private ReadOnlyMemory<byte> _bytes;"]);

    foreach (var (kind, name) in CollectionsMarshal.AsSpan(variants))
    {
        var choice = $"{enumName}.{name}";
        string getter;
        string setter;
        if (step)
        {
            getter = $"{tag} == {choice} ? ({kind})_step! : null!";
            setter = $"_step = value; {tag} = value == null ? {enumName}.None : {choice};";
        }
        else
        {
            var (read, assign) = kind switch
            {
                "Null" => ("NullValue.NullValue", string.Empty),
                "String" when cacheValue => ("_reference as string ?? (EncodedTextMemory is { } bytes ? WireReader.Utf8.GetString(bytes.Span) : string.Empty)", "_reference = value;"),
                "String" => ("_text ?? string.Empty", "_text = value;"),
                "Bytes" when cacheValue => ($"{tag} == {choice} ? WireByteRange.View(_reference, _bits) : default", "WireByteRange.Store(value, out _reference, out _bits);"),
                "Bytes" => ($"{tag} == {choice} ? _bytes : default", "_bytes = value;"),
                "Int64" => ($"{tag} == {choice} ? _bits : 0", "_bits = value;"),
                "Double" => ($"{tag} == {choice} ? BitConverter.Int64BitsToDouble(_bits) : 0", "_bits = BitConverter.DoubleToInt64Bits(value);"),
                "Bool" => ($"{tag} == {choice} && _bits != 0", "_bits = value ? 1 : 0;"),
                _ => throw new InvalidDataException($"Unknown union field {kind}."),
            };
            var clear = (cacheValue, kind) switch
            {
                (true, "Bytes" or "String") => string.Empty,
                (true, _) => "_reference = null; ",
                (false, "String") => "_bytes = default; ",
                (false, "Bytes") => "_text = null; ",
                _ => "_text = null; _bytes = default; ",
            };
            getter = read;
            setter = $"{clear}{assign} {tag} = {choice};".Trim();
        }

        lines.AddRange([
            $"    internal {Declaration(kind)} {name}",
            "    {",
            $"        get => {getter};",
            $"        set {{ {setter} }}",
            "    }",
        ]);
    }
}
