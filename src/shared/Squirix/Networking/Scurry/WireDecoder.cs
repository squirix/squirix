namespace Squirix.Networking.Scurry;

internal delegate T WireDecoder<out T>(ref WireReader reader);
