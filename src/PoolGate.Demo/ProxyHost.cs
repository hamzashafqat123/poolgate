using PoolGate.Proxy;

namespace PoolGate.Demo;

/// <summary>Starts the proxy with the application. On Ctrl+C or SIGTERM running transactions may finish first.</summary>
internal sealed class ProxyHost(ProxyServer proxy, Traffic traffic, PostgresCounter counter) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        proxy.Start();
        counter.Start();
        traffic.SetClients(120);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await traffic.StopAsync();
        await proxy.StopAsync();
        await counter.StopAsync();
    }
}
