using System.Threading.RateLimiting;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddReverseProxy().LoadFromConfig(builder.Configuration.GetSection("ReverseProxy"));
builder.Services.AddRateLimiter(o =>
{
    // Load shedding: beyond this many in-flight requests, fail fast instead of queueing.
    o.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(_ =>
        RateLimitPartition.GetConcurrencyLimiter("all", _ => new ConcurrencyLimiterOptions { PermitLimit = 2000, QueueLimit = 0 }));

    // Fairness: token bucket per client address (use the authenticated client id once auth is added).
    var perSecond = builder.Configuration.GetValue("RateLimit:PerSecond", 500);
    o.AddPolicy("per-client", http => RateLimitPartition.GetTokenBucketLimiter(
        http.Connection.RemoteIpAddress?.ToString() ?? "unknown",
        _ => new TokenBucketRateLimiterOptions
        {
            TokenLimit = perSecond * 2, TokensPerPeriod = perSecond,
            ReplenishmentPeriod = TimeSpan.FromSeconds(1), QueueLimit = 0
        }));

    o.OnRejected = (ctx, _) =>
    {
        var res = ctx.HttpContext.Response;
        var limited = ctx.Lease.TryGetMetadata(MetadataName.RetryAfter, out var after);
        res.StatusCode = limited ? StatusCodes.Status429TooManyRequests : StatusCodes.Status503ServiceUnavailable;
        res.Headers.RetryAfter = Math.Max(1, (int)Math.Ceiling(after.TotalSeconds)).ToString();
        return ValueTask.CompletedTask;
    };
});

var app = builder.Build();
app.Use(async (ctx, next) =>
{
    const string header = "X-Correlation-Id";
    var id = ctx.Request.Headers[header].FirstOrDefault() ?? Guid.NewGuid().ToString("n");
    ctx.Request.Headers[header] = id;
    ctx.Response.OnStarting(() => { ctx.Response.Headers[header] = id; return Task.CompletedTask; });
    await next();
});
app.UseRateLimiter();
app.MapGet("/health/live", () => Results.Ok()).DisableRateLimiting();
app.MapReverseProxy();
app.Run();
