using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Routing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;

namespace BuildingBlocks;

public sealed class DbReadyCheck<TDb>(IServiceScopeFactory scopes) : IHealthCheck where TDb : DbContext
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken ct = default)
    {
        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<TDb>();
        return await db.Database.CanConnectAsync(ct) ? HealthCheckResult.Healthy() : HealthCheckResult.Unhealthy("database unreachable");
    }
}

public static class HostingExtensions
{
    public static IServiceCollection AddKafkaPublisher(this IServiceCollection services)
    {
        services.TryAddSingleton<KafkaPublisher>();
        return services;
    }

    /// <summary>Registers the producer and the polling outbox relay for one service database.</summary>
    public static IServiceCollection AddOutboxRelay<TDb>(this IServiceCollection services) where TDb : DbContext
    {
        services.AddKafkaPublisher();
        services.AddHostedService<OutboxRelay<TDb>>();
        return services;
    }

    public static IServiceCollection AddDbReadyCheck<TDb>(this IServiceCollection services) where TDb : DbContext
    {
        services.AddHealthChecks().AddCheck<DbReadyCheck<TDb>>("db", tags: new[] { "ready" });
        return services;
    }

    /// <summary>Liveness never touches dependencies; readiness checks the database.</summary>
    public static IEndpointRouteBuilder MapStandardHealth(this IEndpointRouteBuilder app)
    {
        app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
        app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = r => r.Tags.Contains("ready") });
        return app;
    }

    /// <summary>Creates the schema (demo only: use EF migrations in production) and optionally seeds data.</summary>
    public static async Task EnsureDatabaseAsync<TDb>(this IHost host, Func<TDb, CancellationToken, Task>? seed = null) where TDb : DbContext
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                using var scope = host.Services.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<TDb>();
                await db.Database.EnsureCreatedAsync();
                if (seed is not null) await seed(db, CancellationToken.None);
                return;
            }
            catch (Exception) when (attempt < 30)
            {
                await Task.Delay(2000); // database may still be starting
            }
        }
    }
}
