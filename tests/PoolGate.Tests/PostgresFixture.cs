using Npgsql;
using PoolGate.LocalPostgres;

namespace PoolGate.Tests;

/// <summary>One real PostgreSQL for all tests: a local child process, or the server named in POOLGATE_TEST_POSTGRES.</summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    public const string Collection = "postgres";
    public const string Role = "poolgate_test";
    public const string RolePassword = "local-test-only";

    private LocalServer? _local;

    public string AdminConnectionString { get; private set; } = "";

    public async Task InitializeAsync()
    {
        if (Environment.GetEnvironmentVariable("POOLGATE_TEST_POSTGRES") is { Length: > 0 } external)
        {
            AdminConnectionString = external + ";Pooling=false";
        }
        else
        {
            _local = await LocalServer.StartAsync();
            AdminConnectionString = _local.AdminConnectionString;
        }

        await CreateRoleAsync(AdminConnectionString);
    }

    public async Task DisposeAsync()
    {
        if (_local is not null)
        {
            await _local.DisposeAsync();
        }
    }

    public static async Task CreateRoleAsync(string admin) => await RunAsync(admin,
        $"""
        DO $$ BEGIN
            IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{Role}') THEN
                CREATE ROLE {Role} LOGIN PASSWORD '{RolePassword}';
            END IF;
        END $$
        """);

    public static async Task RunAsync(string connectionString, params string[] commands)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        foreach (var sql in commands)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync();
        }
    }
}

[CollectionDefinition(PostgresFixture.Collection)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>;
