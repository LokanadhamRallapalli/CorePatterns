using EventUi;
using EventUi.Components;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.RenderTree;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

#pragma warning disable BL0006 // render tree types are used only by this test renderer

/// Drives the real OrderBoard and DemoBackend: click, pending, confirm, gap reload, dispose.
static class Behaviour
{
    public static async Task RunAsync()
    {
        var feed = new OrderFeed(); var backend = new DemoBackend(feed);
        await using var sp = new ServiceCollection().AddSingleton(feed).AddSingleton<IOrderReadModel>(backend).AddSingleton<IOrderCommands>(backend).BuildServiceProvider();
        await backend.StartAsync(default);
        var r = new TestRenderer(sp);
        await r.Dispatcher.InvokeAsync(r.MountAsync);
        Check("first render shows the snapshot", r.Text().Contains("Placed") && feed.SubscriberCount == 1);
        await r.Dispatcher.InvokeAsync(r.ClickFirstAsync);
        Check("click shows pending, status not guessed", r.Text().Contains("Placed (updating)"));
        await Task.Delay(700);
        Check("event confirms and clears pending", r.Text().Contains("Paid") && !r.Text().Contains("updating"));
        Check("duplicate event did not advance the version twice", (await backend.GetSnapshotAsync(default)).Single(x => x.OrderId == 1).Version == 2);
        var before = r.Renders; feed.ReportGap(); await Task.Delay(100);
        Check("a reported gap reloads the view", r.Renders > before);
        await r.DisposeAsync();
        Check("dispose removes the subscription", feed.SubscriberCount == 0);
        await backend.StopAsync(default);
    }

    private static void Check(string name, bool ok)
    {
        Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {name}");
        if (!ok) Environment.ExitCode = 1;
    }

    private sealed class TestRenderer(IServiceProvider sp) : Renderer(sp, NullLoggerFactory.Instance)
    {
        private int _id;
        public int Renders;
        public override Dispatcher Dispatcher { get; } = Dispatcher.CreateDefault();
        protected override void HandleException(Exception e) => throw e;
        protected override Task UpdateDisplayAsync(in RenderBatch batch) { Renders++; return Task.CompletedTask; }
        public Task MountAsync() { _id = AssignRootComponentId(InstantiateComponent(typeof(OrderBoard))); return RenderRootComponentAsync(_id); }
        private IEnumerable<RenderTreeFrame> Frames() { var f = GetCurrentRenderTreeFrames(_id); return f.Array.Take(f.Count); }
        public string Text() => string.Concat(Frames().Where(f => f.FrameType == RenderTreeFrameType.Text).Select(f => f.TextContent + "|")).Replace("| (", " (");
        public Task ClickFirstAsync() => DispatchEventAsync(Frames().First(f => f.FrameType == RenderTreeFrameType.Attribute && f.AttributeEventHandlerId != 0).AttributeEventHandlerId, null, new MouseEventArgs());
    }
}
