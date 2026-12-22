using EventUi;
using EventUi.Components;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddRazorComponents().AddInteractiveServerComponents();
builder.Services.AddSingleton<OrderFeed>();
builder.Services.AddSingleton<DemoBackend>();
builder.Services.AddSingleton<IOrderReadModel>(sp => sp.GetRequiredService<DemoBackend>());
builder.Services.AddSingleton<IOrderCommands>(sp => sp.GetRequiredService<DemoBackend>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<DemoBackend>());

var app = builder.Build();
app.UseAntiforgery();
app.MapStaticAssets();
app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
app.MapGet("/subscribers", (OrderFeed feed) => feed.SubscriberCount);   // for the leak check
app.Run();
