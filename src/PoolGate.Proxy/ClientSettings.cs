using System.Text;
using System.Text.RegularExpressions;
using PoolGate.Core;

namespace PoolGate.Proxy;

/// <summary>
/// Settings from a client's startup packet, such as application_name or TimeZone. PostgreSQL would apply them to the
/// new session. Here the session is shared, so they are applied again each time the client gets a connection.
/// </summary>
internal sealed partial class ClientSettings
{
    private readonly List<KeyValuePair<string, string>> _values = [];

    public ClientSettings(IEnumerable<KeyValuePair<string, string>> startupParameters)
    {
        foreach (var (name, value) in startupParameters)
        {
            if (!SettingName().IsMatch(name))
            {
                throw new ProtocolException("A startup parameter has an invalid name.");
            }

            _values.Add(new(name.ToLowerInvariant(), value));
        }

        _values.Sort((a, b) => string.CompareOrdinal(a.Key, b.Key));
        Key = string.Join('\0', _values.Select(v => $"{v.Key}\0{v.Value}"));
    }

    public string Key { get; }

    /// <summary>Runs before the first message of the client, so that an invalid value is noticed at login.</summary>
    public async Task ApplyAsync(ServerConnection server, CancellationToken cancel)
    {
        var sql = new StringBuilder();
        foreach (var (name, value) in _values)
        {
            if (!server.Defaults.TryGetValue(name, out var current) || !string.Equals(current, value, StringComparison.OrdinalIgnoreCase))
            {
                sql.Append(sql.Length == 0 ? "SELECT " : ", ")
                    .Append("pg_catalog.set_config(").Append(Quote(name)).Append(", ").Append(Quote(value)).Append(", false)");
            }
        }

        if (sql.Length > 0)
        {
            await server.RunAsync(sql.ToString(), "SELECT 1", cancel).ConfigureAwait(false);
        }
    }

    /// <summary>An E'' literal means the same whatever standard_conforming_strings says. The encoding is always UTF-8 here.</summary>
    internal static string Quote(string value) =>
        "E'" + value.Replace(@"\", @"\\", StringComparison.Ordinal).Replace("'", "''", StringComparison.Ordinal) + "'";

    [GeneratedRegex(@"^[A-Za-z_][A-Za-z0-9_$.]{0,127}\z")]
    private static partial Regex SettingName();
}
