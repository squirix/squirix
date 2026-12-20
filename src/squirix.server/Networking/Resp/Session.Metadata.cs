using System;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Resp;

/// <content>Holds the RESP connection metadata.</content>
internal sealed partial class Session
{
    private sealed class Metadata
    {
        private const string ServerVersion = BuildMetadata.InformationalVersion;

        private static readonly byte[] ServerInfo = [.. "# Server\r\nredis_mode:standalone\r\n"u8];
        private static readonly byte[] ReplicationInfo = [.. "# Replication\r\nrole:master\r\nconnected_slaves:0\r\n"u8];
        private static readonly byte[] ClusterInfo = [.. "# Cluster\r\ncluster_enabled:0\r\n"u8];
        private static readonly byte[] AllInfo = [.. ServerInfo, .. "\r\n"u8, .. ReplicationInfo, .. "\r\n"u8, .. ClusterInfo];

        // A range ingress is a single RESP endpoint, with no Redis Cluster map or global primary role.
        private static readonly byte[] RangeReplicationInfo = [.. "# Replication\r\n"u8];
        private static readonly byte[] AllRangeInfo = [.. ServerInfo, .. "\r\n"u8, .. RangeReplicationInfo, .. "\r\n"u8, .. ClusterInfo];

        private static readonly byte[] ClusterServer = [.. "# Server\r\nredis_mode:cluster\r\n"u8];
        private static readonly byte[] ClusterEnabled = [.. "# Cluster\r\ncluster_enabled:1\r\n"u8];
        private static readonly byte[] AllClusterInfo = [.. ClusterServer, .. "\r\n"u8, .. ReplicationInfo, .. "\r\n"u8, .. ClusterEnabled];

        private static readonly Response ClusterDown = Response.Encoded([.. "-CLUSTERDOWN The cluster has no committed serving map\r\n"u8]);
        private static readonly Response NoSlots = Response.Encoded([.. "-ERR Redis Cluster discovery is unavailable for range routing\r\n"u8]);
        private static readonly byte[] ReadyInfo = [.. "cluster_state:ok\r\n"u8];

        private readonly long _id;
        private readonly IClusterTopologyDiscovery? _topology;
        private readonly string _nodeId;
        private bool _asking;

        internal Metadata(long id, IClusterTopologyDiscovery? topology, string nodeId)
        {
            _id = id;
            _topology = topology;
            _nodeId = nodeId;
        }

        internal bool IsDynamic => _topology != null;

        private bool SupportsSlots => _topology is { UsesRangeMap: false };

        internal ReadOnlyMemory<byte> Name { private get; set; }

        internal static Response Cluster(RequestReader request) => request.Count switch
        {
            < 2 => Response.Arity,
            _ when !request.IsCommand(1, "KEYSLOT"u8) => Response.Unknown,
            3 => Response.Integer(RedisHashSlot.GetSlot(request[2].Span)),
            _ => Response.Arity,
        };

        internal static bool IsValidName(ReadOnlySpan<byte> name) =>
            name.Length <= 256 && (name.IsEmpty || !name.ContainsAnyExceptInRange("!"u8[0], "~"u8[0]));

        internal Response Info(RequestReader request) => request.Count switch
        {
            1 => Response.Bulk(_topology is { UsesRangeMap: true } ? AllRangeInfo : SupportsSlots ? AllClusterInfo : AllInfo),
            2 when request.IsCommand(1, "server"u8) => Response.Bulk(SupportsSlots ? ClusterServer : ServerInfo),
            2 when request.IsCommand(1, "replication"u8) => Response.Bulk(_topology is { UsesRangeMap: true } ? RangeReplicationInfo : ReplicationInfo),
            2 when request.IsCommand(1, "cluster"u8) => Response.Bulk(SupportsSlots ? ClusterEnabled : ClusterInfo),
            2 => Response.Bulk(ReadOnlyMemory<byte>.Empty),
            _ => Response.Arity,
        };

        internal async ValueTask<Response> ClusterAsync(RequestReader request, bool resp3, CancellationToken token)
        {
            if (!SupportsSlots)
                return NoSlots;

            if (request.Count < 2 || request.IsCommand(1, "KEYSLOT"u8))
                return Cluster(request);

            if (request.Count != 2)
                return Response.Arity;

            var topology = await _topology!.ReadAsync(token).ConfigureAwait(false);
            if (topology == null)
                return ClusterDown;
            if (topology.Version == 2)
                return NoSlots;

            var replies = new ClusterDiscoveryReplies(topology);
            if (request.IsCommand(1, "SLOTS"u8))
                return replies.Slots();

            if (request.IsCommand(1, "SHARDS"u8))
                return replies.Shards(resp3);

            var nodeListing = request.IsCommand(1, "NODES"u8);
            var info = request.IsCommand(1, "INFO"u8);
            return (nodeListing, info) switch
            {
                (true, _) => replies.Nodes(_nodeId),
                (_, true) => Response.Bulk(ReadyInfo),
                _ => Response.Unknown,
            };
        }

        internal bool TakeAsking()
        {
            var allowed = _asking;
            _asking = false;
            return allowed;
        }

        internal Response Asking(int arguments)
        {
            if (!SupportsSlots)
                return NoSlots;

            if (arguments != 1)
                return Response.Arity;

            _asking = true;
            return Response.Ok;
        }

        internal Response Client(RequestReader request) => request.Count switch
        {
            2 when request.IsCommand(1, "ID"u8) => Response.Integer(_id),
            2 when request.IsCommand(1, "GETNAME"u8) => Name.IsEmpty ? default : Response.Bulk(Name),
            3 when request.IsCommand(1, "SETNAME"u8) => SetName(request[2]),
            4 when request.IsCommand(1, "SETINFO"u8) => SetInfo(request),
            _ => Response.Unknown,
        };

        internal Response Hello(bool resp3)
        {
            var range = _topology is { UsesRangeMap: true };
            var header = resp3 ? (range ? "%6\r\n" : "%7\r\n") : (range ? "*12\r\n" : "*14\r\n");
            var version = resp3 ? 3 : 2;
            var mode = SupportsSlots ? "cluster" : "standalone";
            var role = range ? string.Empty : "$4\r\nrole\r\n$6\r\nmaster\r\n";
            var metadata = string.Create(
                CultureInfo.InvariantCulture,
                $"{header}$6\r\nserver\r\n$7\r\nsquirix\r\n$7\r\nversion\r\n${ServerVersion.Length}\r\n{ServerVersion}\r\n$5\r\nproto\r\n:{version}\r\n$2\r\nid\r\n:{_id}\r\n$4\r\nmode\r\n${mode.Length}\r\n{mode}\r\n{role}$7\r\nmodules\r\n*0\r\n");
            return Response.Encoded(Encoding.ASCII.GetBytes(metadata));
        }

        private static Response SetInfo(RequestReader request)
        {
            var validAttribute = request.IsCommand(2, "LIB-NAME"u8) || request.IsCommand(2, "LIB-VER"u8);
            return validAttribute && IsValidName(request[3].Span) ? Response.Ok : Response.Syntax;
        }

        private Response SetName(ReadOnlyMemory<byte> name)
        {
            if (!IsValidName(name.Span))
                return Response.Syntax;
            Name = name.ToArray();
            return Response.Ok;
        }
    }
}
