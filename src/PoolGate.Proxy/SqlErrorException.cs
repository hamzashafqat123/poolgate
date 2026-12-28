namespace PoolGate.Proxy;

/// <summary>An error with an SQLSTATE: one that PostgreSQL reported, or one that a client gets from the proxy.</summary>
public sealed class SqlErrorException(string code, string message) : Exception(message)
{
    public const string AdminShutdown = "57P01";
    public const string CannotConnectNow = "57P03";
    public const string ConnectionFailure = "08006";
    public const string FeatureNotSupported = "0A000";
    public const string InvalidDatabase = "3D000";
    public const string InvalidPassword = "28P01";
    public const string ProgramLimitExceeded = "54000";
    public const string ProtocolViolation = "08P01";
    public const string QueryCanceled = "57014";
    public const string TooManyConnections = "53300";

    public string Code { get; } = code;
}
