# Event-driven UI with Blazor: sample and experiments

Needs the .NET 10 SDK.

    dotnet run --project Web                       # demo page
    dotnet run --project Experiments -c Release    # behaviour checks, then experiments E5a and E5b

- `Web/Messaging.cs`: event feed, version-checked view state, in-memory backend standing in for the service, outbox, broker and projection
- `Web/Components/OrderBoard.razor`: the live component
- `Experiments/`: a test renderer that drives the real component, and both experiments
- `Experiments/results.txt`: recorded output

What was tested: the project builds, the behaviour checks pass and the experiments ran on .NET SDK 10.0.116 (Ubuntu 24.04, 2 cores).
What was not: the page has not been exercised in a browser, because the build machine could not download the package that carries
`blazor.web.js`. It was built there with `-p:RequiresAspNetWebAssets=false`; do not use that switch for the demo page.
E5b timings depend on the machine. E5a and the render counts should repeat.

Before production use: replace DemoBackend with your services and broker, authorise each subscription, and call
`OrderFeed.ReportGap()` whenever a broker or SignalR connection is restored.
