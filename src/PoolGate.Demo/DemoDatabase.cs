using Npgsql;
using PoolGate.Proxy;

namespace PoolGate.Demo;

/// <summary>Creates the role, the database and the table of the demo, if they do not exist yet.</summary>
internal static class DemoDatabase
{
    public static async Task CreateAsync(string admin, PoolOptions pool)
    {
        var database = pool.Database.Length > 0 ? pool.Database : pool.Name;
        await using (var server = NpgsqlDataSource.Create(admin))
        {
            if (!await ExistsAsync(server, "SELECT 1 FROM pg_roles WHERE rolname = $1", pool.User))
            {
                // CREATE ROLE takes no parameters, so PostgreSQL does the quoting. The text is not logged.
                await using var quote = server.CreateCommand("SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', $1, $2)");
                quote.Parameters.AddWithValue(pool.User);
                quote.Parameters.AddWithValue(pool.Password);
                await RunAsync(server, (string)(await quote.ExecuteScalarAsync())!);
            }

            if (!await ExistsAsync(server, "SELECT 1 FROM pg_database WHERE datname = $1", database))
            {
                await RunAsync(server, $"CREATE DATABASE {Quote(database)} OWNER {Quote(pool.User)}");
            }
        }

        await using var direct = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(admin) { Username = pool.User, Password = pool.Password, Database = database }.ConnectionString);
        await RunAsync(direct, "CREATE TABLE IF NOT EXISTS orders (client int NOT NULL, number bigint NOT NULL)");
        await RunAsync(direct, "TRUNCATE orders");
    }

    private static string Quote(string name) => new NpgsqlCommandBuilder().QuoteIdentifier(name);

    private static async Task<bool> ExistsAsync(NpgsqlDataSource source, string sql, string name)
    {
        await using var command = source.CreateCommand(sql);
        command.Parameters.AddWithValue(name);
        return await command.ExecuteScalarAsync() is not null;
    }

    private static async Task RunAsync(NpgsqlDataSource source, string sql)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync();
    }
}

/// <summary>What pg_stat_activity says about the connections of the pool.</summary>
/// <param name="Connections">Now.</param>
/// <param name="Most">The highest number seen since the start.</param>
/// <param name="Error">Why PostgreSQL could not be asked, if so.</param>
public sealed record PostgresCount(long Connections, long Most, string? Error);

/// <summary>Counts the connections of the pool on a connection of its own, which does not go through PoolGate.</summary>
internal sealed class PostgresCounter(string admin, PoolOptions pool)
{
    private readonly CancellationTokenSource _stop = new();
    private Task _counting = Task.CompletedTask;

    public PostgresCount Latest { get; private set; } = new(0, 0, null);

    public void Start() => _counting = CountAsync();

    public async Task StopAsync()
    {
        await _stop.CancelAsync();
        await _counting;
    }

    private async Task CountAsync()
    {
        while (!_stop.IsCancellationRequested)
        {
            try
            {
                await using var connection = new NpgsqlConnection(admin);
                await connection.OpenAsync(_stop.Token);
                await using var command = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity WHERE usename = $1", connection)
                {
                    Parameters = { new() { Value = pool.User } },
                };
                while (true)
                {
                    var count = (long)(await command.ExecuteScalarAsync(_stop.Token))!;
                    Latest = new PostgresCount(count, Math.Max(count, Latest.Most), null);
                    await Task.Delay(200, _stop.Token);
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (NpgsqlException)
            {
                Latest = new PostgresCount(0, Latest.Most, "PostgreSQL does not answer.");
                await Task.WhenAny(Task.Delay(1000, _stop.Token));
            }
        }
    }
}
