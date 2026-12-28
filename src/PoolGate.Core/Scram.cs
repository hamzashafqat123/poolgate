using System.Security.Cryptography;
using System.Text;

namespace PoolGate.Core;

/// <summary>
/// What a server stores about a password for SCRAM-SHA-256 (RFC 5802, RFC 7677). It proves a password but does not
/// contain it. The text form is the one PostgreSQL keeps in pg_authid.
/// </summary>
public sealed record ScramVerifier(int Iterations, byte[] Salt, byte[] StoredKey, byte[] ServerKey)
{
    private const string Prefix = "SCRAM-SHA-256$";

    /// <summary>Reads a stored verifier, or derives one from a plain password.</summary>
    public static ScramVerifier FromSecret(string secret)
    {
        if (secret.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return Parse(secret);
        }

        if (secret.Length == 0)
        {
            throw new ArgumentException("An empty password is not allowed.");
        }

        if (secret.Any(c => c is < ' ' or > '~'))
        {
            throw new ArgumentException("A plain password must be printable ASCII. Use a SCRAM-SHA-256 verifier instead.");
        }

        return Create(secret, RandomNumberGenerator.GetBytes(16), 4096);
    }

    public static ScramVerifier Create(string password, byte[] salt, int iterations)
    {
        var salted = Scram.SaltPassword(password, salt, iterations);
        return new ScramVerifier(iterations, salt,
            SHA256.HashData(Scram.ClientKey(salted)), Scram.ServerKey(salted));
    }

    public override string ToString() =>
        $"{Prefix}{Iterations}:{Convert.ToBase64String(Salt)}${Convert.ToBase64String(StoredKey)}:{Convert.ToBase64String(ServerKey)}";

    private static ScramVerifier Parse(string text)
    {
        var parts = text[Prefix.Length..].Split(':', '$');
        try
        {
            if (parts.Length == 4 && int.TryParse(parts[0], out var iterations) && iterations > 0)
            {
                var verifier = new ScramVerifier(iterations, Convert.FromBase64String(parts[1]),
                    Convert.FromBase64String(parts[2]), Convert.FromBase64String(parts[3]));
                if (verifier.Salt.Length > 0 && verifier.StoredKey.Length == 32 && verifier.ServerKey.Length == 32)
                {
                    return verifier;
                }
            }
        }
        catch (FormatException)
        {
            // Falls through to the error below, which does not repeat the secret.
        }

        throw new ArgumentException("The SCRAM-SHA-256 verifier is not valid.");
    }
}

public sealed class ScramException(string message) : Exception(message);

/// <summary>The server side of one login: a client proves that it knows the password.</summary>
public sealed class ScramServer
{
    private readonly ScramVerifier _verifier;
    private readonly string _header;
    private readonly string _clientFirst;
    private readonly string _nonce;

    public ScramServer(ScramVerifier verifier, string clientFirstMessage)
    {
        _verifier = verifier;

        // "n,," or "y,,": no channel binding, because there is no TLS here.
        var parts = clientFirstMessage.Split(',');
        if (parts.Length < 4 || parts[0] is not ("n" or "y") || parts[1].Length > 0 || !parts[2].StartsWith("n=", StringComparison.Ordinal))
        {
            throw new ScramException("The first SCRAM message is not valid.");
        }

        var clientNonce = Scram.Attribute(parts[3], 'r');
        if (clientNonce.Length is 0 or > 256)
        {
            throw new ScramException("The SCRAM nonce has a wrong length.");
        }

        _header = parts[0] + ",,";
        _clientFirst = clientFirstMessage[_header.Length..];
        _nonce = clientNonce + Convert.ToBase64String(RandomNumberGenerator.GetBytes(18));
        FirstMessage = $"r={_nonce},s={Convert.ToBase64String(verifier.Salt)},i={verifier.Iterations}";
    }

    public string FirstMessage { get; }

    /// <summary>Returns the final message, or null if the proof is wrong.</summary>
    public string? Finish(string clientFinalMessage)
    {
        var proofAt = clientFinalMessage.LastIndexOf(",p=", StringComparison.Ordinal);
        if (proofAt < 0)
        {
            throw new ScramException("The final SCRAM message has no proof.");
        }

        var withoutProof = clientFinalMessage[..proofAt];
        var parts = withoutProof.Split(',');
        if (parts.Length < 2
            || Scram.Attribute(parts[0], 'c') != Convert.ToBase64String(Encoding.UTF8.GetBytes(_header))
            || Scram.Attribute(parts[1], 'r') != _nonce)
        {
            throw new ScramException("The final SCRAM message does not belong to this login.");
        }

        var proof = Scram.Base64(clientFinalMessage[(proofAt + 3)..]);
        if (proof.Length != 32)
        {
            throw new ScramException("The SCRAM proof has a wrong length.");
        }

        var signed = Encoding.UTF8.GetBytes($"{_clientFirst},{FirstMessage},{withoutProof}");
        var clientKey = Scram.Xor(proof, HMACSHA256.HashData(_verifier.StoredKey, signed));
        return CryptographicOperations.FixedTimeEquals(SHA256.HashData(clientKey), _verifier.StoredKey)
            ? "v=" + Convert.ToBase64String(HMACSHA256.HashData(_verifier.ServerKey, signed))
            : null;
    }
}

/// <summary>The client side of one login, used towards PostgreSQL. It also checks that the server knows the password.</summary>
public sealed class ScramClient(string password)
{
    // A server could ask for so much work that the login never ends.
    private const int MaxIterations = 1_000_000;

    private readonly string _nonce = Convert.ToBase64String(RandomNumberGenerator.GetBytes(18));
    private byte[] _expectedSignature = [];

    public string FirstMessage => "n,," + Bare;

    private string Bare => $"n=,r={_nonce}";

    public string Answer(string serverFirstMessage)
    {
        var parts = serverFirstMessage.Split(',');
        if (parts.Length < 3)
        {
            throw new ScramException("PostgreSQL sent a SCRAM message that is not valid.");
        }

        var nonce = Scram.Attribute(parts[0], 'r');
        var salt = Scram.Base64(Scram.Attribute(parts[1], 's'));
        if (!nonce.StartsWith(_nonce, StringComparison.Ordinal) || nonce.Length == _nonce.Length || nonce.Length > 512
            || !int.TryParse(Scram.Attribute(parts[2], 'i'), out var iterations) || iterations is < 1 or > MaxIterations)
        {
            throw new ScramException("PostgreSQL sent a SCRAM message that is not acceptable.");
        }

        var salted = Scram.SaltPassword(password, salt, iterations);
        var withoutProof = $"c=biws,r={nonce}";
        var signed = Encoding.UTF8.GetBytes($"{Bare},{serverFirstMessage},{withoutProof}");
        var clientKey = Scram.ClientKey(salted);
        var proof = Scram.Xor(clientKey, HMACSHA256.HashData(SHA256.HashData(clientKey), signed));
        _expectedSignature = HMACSHA256.HashData(Scram.ServerKey(salted), signed);
        return $"{withoutProof},p={Convert.ToBase64String(proof)}";
    }

    public void CheckServer(string serverFinalMessage)
    {
        var signature = Scram.Base64(Scram.Attribute(serverFinalMessage.Split(',')[0], 'v'));
        if (_expectedSignature.Length == 0 || !CryptographicOperations.FixedTimeEquals(signature, _expectedSignature))
        {
            throw new ScramException("The server could not prove that it knows the password.");
        }
    }
}

internal static class Scram
{
    public static byte[] SaltPassword(string password, byte[] salt, int iterations) =>
        Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(password), salt, iterations, HashAlgorithmName.SHA256, 32);

    public static byte[] ClientKey(byte[] salted) => HMACSHA256.HashData(salted, "Client Key"u8);

    public static byte[] ServerKey(byte[] salted) => HMACSHA256.HashData(salted, "Server Key"u8);

    public static byte[] Xor(byte[] left, byte[] right) => [.. left.Zip(right, (a, b) => (byte)(a ^ b))];

    public static string Attribute(string part, char name) =>
        part.Length >= 2 && part[0] == name && part[1] == '='
            ? part[2..]
            : throw new ScramException($"A SCRAM message has no '{name}'.");

    public static byte[] Base64(string text)
    {
        try
        {
            return Convert.FromBase64String(text);
        }
        catch (FormatException)
        {
            throw new ScramException("A SCRAM message contains invalid base64.");
        }
    }
}
