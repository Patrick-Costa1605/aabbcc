using System.Diagnostics;

namespace Lab.Messaging.Web;

public sealed record MeasureStatus(bool Running, string Step, string? Error);

/// <summary>As medições da página Comparação. As mesmas nas duas plataformas, uma plataforma de cada vez.</summary>
public sealed class Measurements(ILabBroker broker, ILabPlatform platform, LabSession lab)
{
    private const int Count = 50_000, Runs = 3, Requests = 150, PaceMs = 40;
    private readonly Lock _gate = new();
    private Task _task = Task.CompletedTask;
    private volatile string _step = "";
    private volatile string? _error;

    public MeasureStatus Status => new(!_task.IsCompleted, _step, _error);

    /// <summary>Desempenho (uma plataforma de cada vez) ou falhas (as duas podem correr ao mesmo tempo: é quase só esperar).</summary>
    public void Start(bool failures)
    {
        lock (_gate)
        {
            if (!_task.IsCompleted) throw new InvalidOperationException("Já há uma medição a correr.");
            _error = null;
            _step = "a preparar";
            _task = Task.Run(async () =>
            {
                try { await (failures ? FailuresAsync() : RunAsync()); _step = "terminado"; }
                catch (Exception ex) { _error = ex.Message; _step = "falhou"; }
            });
        }
    }

    private async Task FailuresAsync()
    {
        try
        {
            _step = "a desligar um programa";
            await lab.MeasureRecoveryAsync(frozen: false);
            _step = "a bloquear um programa";
            await lab.MeasureRecoveryAsync(frozen: true);
        }
        finally { await lab.ResetAsync(); }
    }

    private async Task RunAsync()
    {
        await lab.ResetAsync(); // o laboratório a trabalhar estragava os números
        var env = lab.Env;
        var topic = $"lab.medicao.{Guid.NewGuid().ToString("N")[..6]}";
        var requests = topic + ".pedido";
        void Save(string key, string conditions, params double[] values)
        {
            var sorted = values.Order().ToArray();
            ResultStore.Save(broker.Name, key, new(Math.Round(sorted[sorted.Length / 2], 1),
                sorted.Length > 1 ? Math.Round(sorted[0], 1) : null, sorted.Length > 1 ? Math.Round(sorted[^1], 1) : null,
                env, conditions, DateTimeOffset.Now));
        }

        try
        {
            // Cada plataforma confirma como é habitual nela: Kafka em lote a cada 5 s, Pulsar mensagem a mensagem.
            async Task<BenchResult> LoadAsync(int count, int parallel, int paceMs = 0)
            {
                await using var bus = broker.CreateBus(env, new BusSpec("medicao") { PeriodicAck = broker.HasPartitions });
                var result = await Bench.RunAsync(broker, env, bus, topic, count, 200, parallel, TimeSpan.FromSeconds(120), CancellationToken.None, paceMs);
                if (result.Received < count) throw new InvalidOperationException($"Só chegaram {result.Received} de {count} mensagens em 120 s.");
                return result;
            }

            _step = "aquecimento";
            await LoadAsync(5000, 100);

            _step = "atraso com pouca carga";
            var light = await LoadAsync(150, 1, PaceMs);
            Save("atraso_p50", $"150 mensagens, uma a cada {PaceMs} ms", light.P50);
            Save("atraso_p99", $"150 mensagens, uma a cada {PaceMs} ms", light.P99);

            var load = new List<BenchResult>();
            for (var run = 1; run <= Runs; run++)
            {
                _step = $"carga máxima, repetição {run} de {Runs}";
                load.Add(await LoadAsync(Count, 100));
            }

            var how = $"{Count / 1000} mil mensagens de 200 bytes, {Runs} repetições";
            Save("debito", how, [.. load.Select(r => r.ConsumePerSecond)]);
            Save("carga_p50", how, [.. load.Select(r => r.P50)]);
            Save("carga_p99", how, [.. load.Select(r => r.P99)]);

            _step = "pedido-resposta";
            await broker.EnsureAsync(env, broker.HasPartitions ? [requests, "lab.inbox"] : [requests]);
            await using var service = broker.CreateBus(env, new BusSpec("medicao-servico"));
            await using var caller = broker.CreateBus(env, new BusSpec("medicao-pedidos"));
            await using var _ = service.Respond(requests, "medicao", (_, _) => Task.FromResult(Reply.Ok("ok")));
            var times = new List<double>();
            for (var i = -20; i < Requests; i++) // os primeiros 20 abrem ligações e não contam
            {
                await Task.Delay(PaceMs);
                var clock = Stopwatch.StartNew();
                await caller.RequestAsync(requests, "L1", TimeSpan.FromSeconds(15), $"L{i}");
                if (i >= 0) times.Add(clock.Elapsed.TotalMilliseconds);
            }

            times.Sort();
            Save("pedido_p50", $"{Requests} pedidos, um a cada {PaceMs} ms", times[times.Count / 2]);
            Save("pedido_p95", $"{Requests} pedidos, um a cada {PaceMs} ms", times[(int)(times.Count * 0.95)]);
        }
        finally
        {
            // As mensagens de teste não ficam a ocupar o disco do servidor.
            await platform.DeleteTopicsAsync(env, [topic, topic + Delivery.DeadLetterSuffix, requests]);
        }
    }
}
