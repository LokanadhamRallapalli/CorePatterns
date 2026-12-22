using System.Diagnostics;
using EventUi;
using EventUi.Components;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

static string Ci(IReadOnlyList<double> x, double t)
{
    var m = x.Average(); var sd = Math.Sqrt(x.Sum(v => (v - m) * (v - m)) / (x.Count - 1));
    return $"{m:F2} +/- {t * sd / Math.Sqrt(x.Count):F2}";
}

await Behaviour.RunAsync();

// E5a. View correctness: 200 orders, 5 versions each at random times in 60 s. 2% of events are
// redelivered 1-5 s later. The page opens at a random time in 5-25 s; its snapshot takes 200 ms
// and is read at the start of that call. It is disconnected for 5 s at a random time in 30-50 s.
Console.WriteLine("E5a wrong orders at the end, % of 200 (mean +/- 95% CI, 30 runs)");
foreach (var (name, guard, subscribeFirst, resync) in new[] {
    ("apply every event; load then subscribe", false, false, false),
    ("version check; load then subscribe", true, false, false),
    ("version check; subscribe then load", true, true, false),
    ("version check; subscribe then load; reload on reconnect", true, true, true),
    ("apply every event; subscribe then load; reload on reconnect", false, true, true) })
{
    var wrong = new List<double>();
    for (var seed = 1; seed <= 30; seed++)
    {
        var r = new Random(seed);
        var src = new List<(double T, OrderEvent E)>(); var dup = new List<(double T, OrderEvent E)>();
        for (var o = 0; o < 200; o++)
        {
            var ts = Enumerable.Range(0, 5).Select(_ => r.NextDouble() * 60).Order().ToArray();
            for (var v = 1; v <= 5; v++)
            {
                var e = new OrderEvent(o, v, "v" + v, Guid.Empty); src.Add((ts[v - 1], e));
                if (r.NextDouble() < .02) dup.Add((ts[v - 1] + 1 + 4 * r.NextDouble(), e));
            }
        }
        double open = 5 + 20 * r.NextDouble(), off = 30 + 20 * r.NextDouble(), on = off + 5;
        IEnumerable<OrderRow> Snap(double t) => src.Where(x => x.T <= t).GroupBy(x => x.E.OrderId)
            .Select(g => g.MaxBy(x => x.E.Version).E).Select(e => new OrderRow(e.OrderId, e.Version, e.Status)).ToList();
        var guarded = new OrderViewState(); var naive = new Dictionary<int, OrderRow>();
        void Put(OrderRow x) { if (guard) guarded.ApplySnapshot([x]); else naive[x.OrderId] = x; }
        var steps = new List<(double T, Action A)>();
        var live = subscribeFirst ? open : open + .2;
        foreach (var (t, e) in src.Concat(dup)) if (t >= live && !(t >= off && t < on)) steps.Add((t, () => Put(new(e.OrderId, e.Version, e.Status))));
        steps.Add((open + .2, () => { foreach (var x in Snap(open)) Put(x); }));
        if (resync) steps.Add((on + .2, () => { foreach (var x in Snap(on)) Put(x); }));
        foreach (var s in steps.OrderBy(s => s.T)) s.A();
        var final = guard ? guarded.Rows().ToDictionary(x => x.OrderId) : naive;
        wrong.Add(Enumerable.Range(0, 200).Count(o => !final.TryGetValue(o, out var x) || x.Version != 5) / 2.0);
    }
    Console.WriteLine($"  {name}: {Ci(wrong, 2.045)}");
}

// E5b. Render cost of the real OrderBoard component: 200 rows, 1,000 events/s for 5 s, 10 runs.
Console.WriteLine("E5b one component, 200 rows, 1,000 events/s for 5 s (mean +/- 95% CI, 10 runs)");
await Run(100); await Run(0);  // warm-up
foreach (var ms in new[] { 0, 50, 100, 250 })
{
    var rs = new List<(double R, double C, double A)>();
    for (var i = 0; i < 10; i++) rs.Add(await Run(ms));
    Console.WriteLine($"  interval {ms} ms: renders {Ci([.. rs.Select(x => x.R)], 2.262)}; CPU ms {Ci([.. rs.Select(x => x.C)], 2.262)}; MB allocated {Ci([.. rs.Select(x => x.A)], 2.262)}");
}

static async Task<(double, double, double)> Run(int interval)
{
    var feed = new OrderFeed(); var rows = new Rows();
    await using var sp = new ServiceCollection().AddSingleton(feed).AddSingleton<IOrderReadModel>(rows).AddSingleton<IOrderCommands>(rows).BuildServiceProvider();
    await using var renderer = new HtmlRenderer(sp, NullLoggerFactory.Instance);
    OrderBoard? board = null;
    await renderer.Dispatcher.InvokeAsync(async () =>
    {
        var root = await renderer.RenderComponentAsync<Host>(ParameterView.FromDictionary(new Dictionary<string, object?> { ["Interval"] = interval, ["Got"] = (Action<OrderBoard>)(b => board = b) }));
    });
    GC.Collect(); await Task.Delay(50);
    var p = Process.GetCurrentProcess(); var c0 = p.TotalProcessorTime; var a0 = GC.GetTotalAllocatedBytes(); var r0 = board!.Renders;
    var sw = Stopwatch.StartNew(); var n = 0;
    while (n < 5000) { while (n < sw.ElapsedMilliseconds && n < 5000) { feed.Publish(new OrderEvent(n % 200, 2 + n / 200, "S" + n, Guid.Empty)); n++; } await Task.Delay(1); }
    await Task.Delay(interval + 100);
    p.Refresh();
    var res = ((double)(board.Renders - r0), (p.TotalProcessorTime - c0).TotalMilliseconds, (GC.GetTotalAllocatedBytes() - a0) / 1e6);
    return res;
}

sealed class Rows : IOrderReadModel, IOrderCommands
{
    public Task<IReadOnlyList<OrderRow>> GetSnapshotAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<OrderRow>>([.. Enumerable.Range(0, 200).Select(i => new OrderRow(i, 1, "S"))]);
    public ValueTask<bool> TryAdvanceAsync(int o, Guid c, CancellationToken ct) => ValueTask.FromResult(true);
}

sealed class Host : ComponentBase
{
    [Parameter] public int Interval { get; set; }
    [Parameter] public Action<OrderBoard>? Got { get; set; }
    protected override void BuildRenderTree(Microsoft.AspNetCore.Components.Rendering.RenderTreeBuilder b)
    {
        b.OpenComponent<OrderBoard>(0); b.AddComponentParameter(1, nameof(OrderBoard.RenderIntervalMs), Interval);
        b.AddComponentReferenceCapture(2, o => Got?.Invoke((OrderBoard)o)); b.CloseComponent();
    }
}
