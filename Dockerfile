# Build
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY Directory.Build.props .editorconfig ./
COPY src/PoolGate.Core/PoolGate.Core.csproj src/PoolGate.Core/
COPY src/PoolGate.Proxy/PoolGate.Proxy.csproj src/PoolGate.Proxy/
COPY src/PoolGate.LocalPostgres/PoolGate.LocalPostgres.csproj src/PoolGate.LocalPostgres/
COPY src/PoolGate.Demo/PoolGate.Demo.csproj src/PoolGate.Demo/
RUN dotnet restore src/PoolGate.Demo/PoolGate.Demo.csproj
COPY src/ src/
RUN dotnet publish src/PoolGate.Demo/PoolGate.Demo.csproj -c Release -o /app --no-restore

# Run
FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
# Both listen on every interface; appsettings.json only names this machine.
ENV URLS=http://+:8080 PoolGate__ListenAddress=0.0.0.0
EXPOSE 8080 6410
COPY --from=build /app .
USER app
ENTRYPOINT ["dotnet", "PoolGate.Demo.dll"]
