using System.Text.Json.Serialization;
using Npgsql;
using PoolGate.Demo;
using PoolGate.LocalPostgres;
using PoolGate.Proxy;

if (args is ["bench", ..])
{
    await Benchmark.RunAsync();
    return;
}

var builder = WebApplication.CreateBuilder(args);
var options = builder.Configuration.GetSection("PoolGate").Get<ProxyOptions>() ?? new ProxyOptions();

// Without a configured server the demo starts its own PostgreSQL.
LocalServer? local = null;
var admin = builder.Configuration.GetConnectionString("Admin");
if (string.IsNullOrEmpty(admin))
{
    Console.WriteLine("Starting PostgreSQL 16. The first time, this downloads it.");
    local = await LocalServer.StartAsync();
    admin = local.AdminConnectionString;
}

var target = new NpgsqlConnectionStringBuilder(admin) { Pooling = false };
foreach (var pool in options.Pools)
{
    (pool.Host, pool.Port) = (target.Host!, target.Port);
}

await DemoDatabase.CreateAsync(target.ConnectionString, options.Pools[0]);

builder.Services.AddSingleton(options);
builder.Services.AddSingleton<ProxyServer>();
builder.Services.AddSingleton(services => new Traffic(services.GetRequiredService<ProxyServer>(), options));
builder.Services.AddSingleton(new PostgresCounter(target.ConnectionString, options.Pools[0]));
builder.Services.AddHostedService<ProxyHost>();
builder.Services.Configure<HostOptions>(host => host.ShutdownTimeout = options.DrainTimeout + TimeSpan.FromSeconds(20));
builder.Services.ConfigureHttpJsonOptions(json => json.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddProblemDetails();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();
app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseSwagger();
app.UseSwaggerUI();
app.UseDefaultFiles();
app.UseStaticFiles();
app.MapAdminApi();
try
{
    await app.RunAsync();
}
finally
{
    if (local is not null)
    {
        await local.DisposeAsync();
    }
}
