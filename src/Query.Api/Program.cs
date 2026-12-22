using BuildingBlocks;
using Microsoft.EntityFrameworkCore;
using Query.Api;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddDbContext<ReadDb>(o => o.UseNpgsql(builder.Configuration.GetConnectionString("Db")));
builder.Services.AddKafkaPublisher(); // dead-letter publishing only
builder.Services.AddDbReadyCheck<ReadDb>();
builder.Services.AddHostedService<ProjectionConsumer>();

builder.Services.AddGraphQLServer()
    .AddQueryType<OrderQueries>(d => d.Name("Query"))
    .AddSubscriptionType<OrderSubscriptions>(d => d.Name("Subscription"))
    .AddTypeExtension<OrderSummaryExtensions>()
    .AddDataLoader<LinesByOrderDataLoader>()
    .AddInMemorySubscriptions()              // use Redis subscriptions when running several replicas
    .AddMaxExecutionDepthRule(12, skipIntrospectionFields: true)
    .ModifyCostOptions(o => { o.MaxFieldCost = 2_000; o.MaxTypeCost = 2_000; o.EnforceCostLimits = true; })
    .ModifyRequestOptions(o => o.ExecutionTimeout = TimeSpan.FromSeconds(5));

var app = builder.Build();
await app.EnsureDatabaseAsync<ReadDb>();
app.UseWebSockets();
app.MapStandardHealth();
app.MapGraphQL();
app.Run();
