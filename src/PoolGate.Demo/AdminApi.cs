using PoolGate.Proxy;

namespace PoolGate.Demo;

/// <summary>Everything the page shows and does.</summary>
public sealed record DemoState(ProxySnapshot Proxy, PostgresCount Postgres, TrafficState Traffic);

internal static class AdminApi
{
    public static void MapAdminApi(this WebApplication app)
    {
        app.MapGet("/health", () => Results.Ok(new { status = "ok" }))
            .WithTags("Admin").WithSummary("The process is up.");

        app.MapGet("/api/state", (ProxyServer proxy) => proxy.Snapshot())
            .WithTags("Admin").WithSummary("Pools, server connections, clients, and who holds what.");

        app.MapGet("/demo/state", (ProxyServer proxy, PostgresCounter postgres, Traffic traffic) =>
                new DemoState(proxy.Snapshot(), postgres.Latest, traffic.Snapshot()))
            .WithTags("Demo").WithSummary("The same, with PostgreSQL's own count and the results of the demo clients.");

        app.MapPut("/demo/clients/{count:int}", (int count, Traffic traffic) =>
            {
                if (count is < 0 or > Traffic.MaxClients)
                {
                    return Results.Problem($"Choose 0 to {Traffic.MaxClients} clients.", statusCode: 400);
                }

                traffic.SetClients(count);
                return Results.NoContent();
            })
            .WithTags("Demo").WithSummary("Sets the number of demo clients.").ProducesProblem(400);

        app.MapPost("/demo/crash", async (Traffic traffic, CancellationToken cancel) => await traffic.CrashAsync(cancel))
            .WithTags("Demo").WithSummary("Eight clients open a transaction, change a setting, and vanish in the middle of a statement.");
    }
}
