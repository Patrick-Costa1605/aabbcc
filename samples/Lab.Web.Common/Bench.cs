using System.Diagnostics;
using System.Globalization;

namespace Lab.Messaging.Web;

public sealed record BenchResult(int Count, int Received, double SendPerSecond, double ConsumePerSecond, double P50, double P95, double P99);

/// <summary>Carga simples e igual para as duas plataformas: N mensagens, um produtor, um consumidor.</summary>
public static class Bench
{
    public static async Task<BenchResult> RunAsync(ILabBroker broker, string env, IMessageBus bus, string subject,
        int count, int size, int parallel, TimeSpan timeout, CancellationToken ct, int paceMs = 0)
    {
        await broker.EnsureAsync(env, [subject, subject + Delivery.DeadLetterSuffix]);

        var run = Guid.NewGuid().ToString("N")[..8];
        var latencies = new double[count];
        var seen = new bool[count];
        var received = 0;
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clock = Stopwatch.StartNew();

        await using var subscription = bus.Subscribe(subject, $"bench-{run}", (message, _) =>
        {
            var parts = message.Body.Split('|');
            if (parts[0] != run) return Task.CompletedTask;
            var i = int.Parse(parts[1], CultureInfo.InvariantCulture);
            if (i < 0) { ready.TrySetResult(); return Task.CompletedTask; }
            if (!seen[i])
            {
                seen[i] = true;
                latencies[i] = clock.Elapsed.TotalMilliseconds - double.Parse(parts[2], CultureInfo.InvariantCulture);
                if (++received == count) done.TrySetResult();
            }

            return Task.CompletedTask;
        });

        // Espera que o consumidor esteja mesmo a ler antes de começar a medir.
        for (var attempt = 0; !ready.Task.IsCompleted && attempt < 60; attempt++)
        {
            await bus.PublishAsync(subject, $"{run}|-1|0", "aquecimento", ct);
            await Task.WhenAny(ready.Task, Task.Delay(500, ct));
        }

        await ready.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

        var filler = new string('x', size);
        var start = clock.Elapsed.TotalSeconds;
        await Parallel.ForEachAsync(Enumerable.Range(0, count),
            new ParallelOptions { MaxDegreeOfParallelism = parallel, CancellationToken = ct },
            async (i, token) =>
            {
                if (paceMs > 0) await Task.Delay(paceMs, token);
                await bus.PublishAsync(subject,
                    string.Create(CultureInfo.InvariantCulture, $"{run}|{i}|{clock.Elapsed.TotalMilliseconds}|{filler}"), $"k{i % 100}", token);
            });
        var sentAt = clock.Elapsed.TotalSeconds - start;

        try { await done.Task.WaitAsync(timeout, ct); }
        catch (TimeoutException) { /* o resultado mostra quantas faltam */ }
        var total = clock.Elapsed.TotalSeconds - start;

        var sorted = latencies.Where((_, i) => seen[i]).OrderBy(x => x).ToArray();
        double P(double q) => sorted.Length == 0 ? 0 : sorted[Math.Max(0, (int)Math.Ceiling(q * sorted.Length) - 1)];
        return new BenchResult(count, sorted.Length, count / sentAt, sorted.Length / total, P(0.50), P(0.95), P(0.99));
    }
}
