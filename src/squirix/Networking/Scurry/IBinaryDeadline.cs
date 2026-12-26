namespace Squirix.Networking.Scurry;

internal interface IBinaryDeadline
{
    long Expires { get; }

    bool IsLive { get; }

    void Expire(long observed);
}
