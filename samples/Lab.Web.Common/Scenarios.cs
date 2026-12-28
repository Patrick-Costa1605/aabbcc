using System.Diagnostics;
using System.Globalization;

namespace Lab.Messaging.Web;

public sealed record Box(string Name, string Status, string Label, long Count, string[] Lines);
public sealed record BoxGroup(string Title, Box[] Boxes);
public sealed record Diagram(string Sender, long Sent, BoxGroup[] Groups);
public sealed record RunState(string Id, bool Running, string Step, int StepNumber, int Steps, ScenarioResult? Result, string? Error, Diagram? Diagram);

/// <summary>Os seis cenários da apresentação (e dois extra). Um de cada vez, do princípio ao fim.</summary>
public sealed class Scenarios(ILabBroker broker, LabState lab, NativeLab native)
{
    private static readonly CultureInfo Pt = CultureInfo.GetCultureInfo("pt-PT");

    private CancellationTokenSource? _cts;
    private Task _task = Task.CompletedTask;
    private string _id = "";
    private volatile string _step = "";
    private int _stepNumber, _steps;
    private ScenarioResult? _result;
    private string? _error;

    public bool Busy => !_task.IsCompleted;

    public async Task StartAsync(string id)
    {
        Func<CancellationToken, Task<ScenarioResult?>> scenario = id switch
        {
            "1" => PubSubAsync,
            "2" => RequestReplyAsync,
            "3" => CrashAsync,
            "4" => FailureAsync,
            "5" => ScaleAsync,
            "6" => PerformanceAsync,
            "rewind" => RewindAsync,
            "delayed" => DelayedAsync,
            _ => throw new InvalidOperationException($"Cenário desconhecido: {id}"),
        };
        if (Busy) throw new InvalidOperationException("Há um cenário a correr. Espere ou carregue em Parar.");

        await CleanAsync();
        _cts = new CancellationTokenSource();
        var ct = _cts.Token;
        _id = id;
        _result = null;
        _error = null;
        _stepNumber = 0;
        _step = "A preparar";
        _task = Task.Run(async () =>
        {
            try
            {
                var result = await scenario(ct);
                if (result is not null)
                {
                    _result = result;
                    ResultStore.Save(broker.Name, result);
                }

                _step = "Terminado";
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                _step = "Parado";
            }
            catch (Exception ex)
            {
                _error = ex.Message;
                _step = "Falhou";
            }
        }, CancellationToken.None);
    }

    public async Task StopAsync()
    {
        _cts?.Cancel();
        try { await _task; } catch (OperationCanceledException) { }
        await lab.StopPublisherAsync();
        await lab.StopRequestsAsync();
    }

    public async Task CleanAsync()
    {
        await StopAsync();
        await native.StopAsync();
        await lab.ResetAsync();
        _id = "";
        _result = null;
        _error = null;
        _step = "";
    }

    public RunState State() => new(_id, Busy, _step, _stepNumber, _steps, _result, _error, Draw());

    // ------------------------------------------------------------------ desenho

    private Diagram? Draw()
    {
        var reading = native.Snapshot(lab.Env);
        if (reading.Running)
        {
            return new Diagram("24 máquinas", reading.Sent,
            [
                new BoxGroup("Cópias da mesma aplicação", reading.Consumers.Select(c => new Box(c.Name,
                    c.Status == "ativo" ? "ok" : c.Status == "recusado" ? "down" : "idle",
                    c.Assignment, c.Count, c.Last.Take(3).ToArray())).ToArray()),
            ]);
        }

        var state = lab.Snapshot();
        if (state.Instances.Length == 0) return null;

        var requests = state.Instances.Any(i => i.Kind == "respondedor");
        return new Diagram(requests ? "Equipamento que pergunta" : "Máquinas",
            requests ? state.Requests.Ok + state.Requests.Errors + state.Requests.Timeouts : state.Publisher.Sent,
            state.Instances.GroupBy(i => i.Group).Select(g => new BoxGroup(
                g.Key switch { "painel" => "Painel de estado", "qualidade" => "Qualidade", "receitas" => "Serviço de receitas", _ => g.Key },
                g.Select(i => new Box(i.Name, i.Failing ? "error" : "ok",
                    i.Failing ? "a falhar" : broker.HasPartitions ? $"partições {(i.Partitions == "" ? "nenhuma" : i.Partitions)}" : "a ler",
                    i.Count, i.Last.Take(3).ToArray())).ToArray())).ToArray());
    }

    // ------------------------------------------------------------------ auxiliares

    private void Step(int number, int total, string text)
    {
        _stepNumber = number;
        _steps = total;
        _step = text;
    }

    private static async Task WaitAsync(Func<bool> condition, int seconds, CancellationToken ct)
    {
        var clock = Stopwatch.StartNew();
        while (!condition() && clock.Elapsed.TotalSeconds < seconds) await Task.Delay(200, ct);
    }

    private async Task JoinAsync(CancellationToken ct, params string[] groups)
    {
        foreach (var group in groups)
        {
            if (group == "receitas") await lab.AddResponderAsync(group);
            else await lab.AddSubscriberAsync(group);
        }

        // Só se começa a enviar quando todos estão mesmo a ler.
        if (broker.HasPartitions)
        {
            await Task.Delay(3000, ct);
            await WaitAsync(() => lab.Snapshot().Instances.All(i => i.Partitions != ""), 30, ct);
        }

        await Task.Delay(2000, ct);
    }

    private ScenarioResult Result(string title, string headline, bool good, string conditions, params Metric[] metrics)
        => new(_id, title, headline, good, metrics,
            $"{broker.Name} · ambiente {lab.Env} · {conditions}", DateTimeOffset.Now);

    private static string N(double value, string format = "0") => value.ToString(format, Pt);

    private static Metric Lost(long lost) => new("perdidas", "Mensagens perdidas", lost, "",
        "Enviadas que nunca foram processadas nem guardadas na fila de erros.");

    // ------------------------------------------------------------------ cenários

    private async Task<ScenarioResult?> PubSubAsync(CancellationToken ct)
    {
        await lab.SetupAsync();
        Step(1, 3, "Ligar duas cópias do Painel e uma aplicação de Qualidade");
        await JoinAsync(ct, "painel", "painel", "qualidade");
        Step(2, 3, "As máquinas enviam 30 mensagens");
        for (var i = 0; i < 30; i++)
        {
            await lab.PublishOnceAsync();
            await Task.Delay(150, ct);
        }

        Step(3, 3, "Confirmar o que chegou");
        long Got(string g) => lab.Snapshot().Publisher.Groups.GetValueOrDefault(g)?.Received ?? 0;
        await WaitAsync(() => Got("painel") >= 30 && Got("qualidade") >= 30, 20, ct);
        var s = lab.Snapshot();
        var split = string.Join(" e ", s.Instances.Where(i => i.Group == "painel").Select(i => $"{i.Count}"));
        var lost = Math.Max(0, s.Publisher.Sent - Got("painel")) + Math.Max(0, s.Publisher.Sent - Got("qualidade"));
        return Result("Publish/subscribe",
            $"{s.Publisher.Sent} mensagens enviadas. A Qualidade recebeu {Got("qualidade")}. O Painel recebeu {Got("painel")}, repartidas pelas duas cópias ({split}).",
            lost == 0, "3 consumidores, 30 mensagens",
            Lost(lost),
            new Metric("atraso_pub", "Atraso típico de entrega", s.Publisher.LatencyP50 ?? 0, "ms",
                "Metade das mensagens chegou em menos do que isto, entre o envio e o processamento."));
    }

    private async Task<ScenarioResult?> RequestReplyAsync(CancellationToken ct)
    {
        await lab.SetupAsync();
        Step(1, 2, "Ligar dois serviços de receitas");
        await JoinAsync(ct, "receitas", "receitas");
        // Os primeiros pedidos abrem ligações e são muito mais lentos: ficam fora das medidas.
        await lab.StartRequests(new RequestBatch(6, 100, 10000, 0));
        await WaitAsync(() => !lab.Snapshot().Requests.Running, 90, ct);
        lab.ClearRequestStats();
        Step(2, 2, "O equipamento faz 20 pedidos; cada 5.º pedido é inválido");
        await lab.StartRequests(new RequestBatch(20, 200, 5000, 5));
        await WaitAsync(() => !lab.Snapshot().Requests.Running, 150, ct);
        var r = lab.Snapshot().Requests;
        return Result("Pedido-resposta",
            $"20 pedidos: {r.Ok} com resposta, {r.Errors} devolveram erro (os inválidos) e {r.Timeouts} ficaram sem resposta.",
            r.Timeouts == 0 && r.Ok > 0, "2 serviços, 20 pedidos (após 6 de aquecimento), limite 5 s",
            new Metric("pedido_p50", "Tempo típico de resposta", r.P50 ?? 0, "ms", "Metade dos pedidos teve resposta em menos do que isto."),
            new Metric("pedido_p95", "Tempo de resposta (95%)", r.P95 ?? 0, "ms", "95 em cada 100 pedidos tiveram resposta em menos do que isto."),
            new Metric("sem_resposta", "Pedidos sem resposta", r.Timeouts, "", "Pedidos que passaram o tempo limite."));
    }

    private async Task<ScenarioResult?> CrashAsync(CancellationToken ct)
    {
        await lab.SetupAsync();
        await lab.SetCommitMode("auto");
        Step(1, 4, "Ligar duas cópias do Painel");
        await JoinAsync(ct, "painel", "painel");
        Step(2, 4, "As máquinas começam a enviar, 5 mensagens por segundo");
        await lab.StartPublisher(200);
        await Task.Delay(8000, ct);
        var victim = lab.Snapshot().Instances.OrderByDescending(i => i.Count).First().Name;
        Step(3, 4, $"A cópia {victim} cai de repente. A outra tem de ficar com o trabalho");
        await lab.CrashAsync(victim);
        await Task.Delay(16000, ct);
        await lab.StopPublisherAsync();
        Step(4, 4, "Parar o envio e contar o que chegou");
        long Got() => lab.Snapshot().Publisher.Groups.GetValueOrDefault("painel")?.Received ?? 0;
        await WaitAsync(() => Got() >= lab.Snapshot().Publisher.Sent, 30, ct);

        var s = lab.Snapshot();
        var lost = Math.Max(0, s.Publisher.Sent - Got());
        var repeated = s.Publisher.Groups.GetValueOrDefault("painel")?.Duplicates ?? 0;
        var measure = s.Measures.FirstOrDefault();
        var recovery = measure is null ? "Não foi possível medir o tempo de recuperação nesta execução." :
            $"A outra cópia assumiu ao fim de {N(measure.Seconds, "0.0")} s.";
        List<Metric> metrics =
        [
            Lost(lost),
            new("repetidas", "Mensagens repetidas", repeated, "",
                "Processadas duas vezes, porque a cópia caiu antes de confirmar. A aplicação tem de as reconhecer."),
        ];
        if (measure is not null)
            metrics.Add(new("recuperacao", "Tempo de recuperação", measure.Seconds, "s", "Da queda até outra cópia receber o trabalho da que caiu."));

        return Result("Uma cópia da aplicação cai",
            $"{recovery} Perdidas: {lost}. Repetidas: {repeated}.", lost == 0,
            "2 consumidores, confirmação a cada 5 s, queda simulada dentro do processo", [.. metrics]);
    }

    private async Task<ScenarioResult?> FailureAsync(CancellationToken ct)
    {
        await lab.SetupAsync();
        await lab.SetCommitMode("mensagem");
        Step(1, 3, "Ligar o Painel");
        await JoinAsync(ct, "painel");
        var name = lab.Snapshot().Instances[0].Name;
        Step(2, 3, "A base de dados 'vai abaixo' e chega uma mensagem");
        await lab.SetFailing(name, true);
        await lab.PublishOnceAsync();
        await WaitAsync(() => lab.Snapshot().Publisher.DeadLettered >= 1, 30, ct);
        Step(3, 3, "A base de dados volta e chegam mais 5 mensagens");
        await lab.SetFailing(name, false);
        for (var i = 0; i < 5; i++)
        {
            await lab.PublishOnceAsync();
            await Task.Delay(300, ct);
        }

        long Got() => lab.Snapshot().Publisher.Groups.GetValueOrDefault("painel")?.Received ?? 0;
        await WaitAsync(() => Got() >= 5, 20, ct);
        var s = lab.Snapshot();
        var failed = s.Publisher.DeadLettered;
        var lost = Math.Max(0, s.Publisher.Sent - Got() - failed);
        return Result("Erro a processar",
            $"A mensagem que falhou foi tentada 3 vezes. Na fila de erros: {failed}. Depois disso processaram-se {Got()} das 5 seguintes. Perdidas: {lost}.",
            lost == 0 && failed == 1, "1 consumidor, 3 tentativas com 0,5 s de intervalo",
            Lost(lost),
            new Metric("fila_erros", "Guardadas na fila de erros", failed, "", "Ficam à espera de alguém as analisar e reenviar."));
    }

    private async Task<ScenarioResult?> ScaleAsync(CancellationToken ct)
    {
        const int Total = 300;
        var modes = broker.HasPartitions ? new[] { "range" } : ["shared", "keyshared"];
        var runs = broker.HasPartitions ? new[] { ("range", 2), ("range", 6) } : [(modes[0], 2), (modes[0], 6), (modes[1], 6)];
        var measured = new List<(string Mode, int Copies, double Seconds, long OutOfOrder, int Working)>();

        foreach (var (mode, copies) in runs)
        {
            var label = native.Info.Modes.First(m => m.Id == mode).Label;
            Step(measured.Count + 1, runs.Length, $"{copies} cópias em modo {label}: processar {Total} mensagens");
            await native.StartAsync(lab.Env, mode);
            for (var i = 2; i < copies; i++) await native.AddAsync();
            await Task.Delay(broker.HasPartitions ? 8000 : 2000, ct);

            var clock = Stopwatch.StartNew();
            await native.SendAsync(Total);
            await WaitAsync(() => native.Snapshot(lab.Env).Received >= Total, 90, ct);
            var seconds = clock.Elapsed.TotalSeconds;
            var s = native.Snapshot(lab.Env);
            if (s.Received < Total) throw new InvalidOperationException($"Só foram processadas {s.Received} de {Total} mensagens.");
            measured.Add((label, copies, seconds, s.OutOfOrder, s.Consumers.Count(c => c.Count > 0)));
            await Task.Delay(2500, ct); // tempo para ver o desenho
        }

        var (two, six) = (measured[0], measured[1]);
        var headline = $"Com 2 cópias: {N(two.Seconds, "0.0")} s. Com 6 cópias: {N(six.Seconds, "0.0")} s, e {six.Working} delas trabalharam.";
        headline += broker.HasPartitions
            ? $" Fora de ordem: {six.OutOfOrder}."
            : $" Em Shared chegaram {six.OutOfOrder} fora de ordem; em Key_Shared, {measured[2].OutOfOrder}.";
        List<Metric> metrics =
        [
            new("tempo_2", "Tempo com 2 cópias", two.Seconds, "s", $"Processar {Total} mensagens, cada uma com 5 a 40 ms de trabalho simulado."),
            new("tempo_6", "Tempo com 6 cópias", six.Seconds, "s", "O mesmo trabalho com o triplo das cópias."),
            new("a_trabalhar", "Cópias que trabalharam (de 6)", six.Working, "", "Cópias que processaram pelo menos uma mensagem."),
            new("fora_ordem", "Fora de ordem (6 cópias, mais rápido)", six.OutOfOrder, "", "Mensagens de uma máquina processadas depois de outra mais recente da mesma máquina."),
        ];
        if (!broker.HasPartitions)
            metrics.Add(new("fora_ordem_chave", "Fora de ordem em Key_Shared", measured[2].OutOfOrder, "", "O mesmo, com cada máquina entregue sempre à mesma cópia."));

        return Result("Mais cópias a ler", headline, true,
            broker.HasPartitions ? $"3 partições, {Total} mensagens, 24 máquinas" : $"sem partições, {Total} mensagens, 24 máquinas", [.. metrics]);
    }

    private async Task<ScenarioResult?> PerformanceAsync(CancellationToken ct)
    {
        const int Count = 5000, Runs = 3;
        var env = lab.Env;
        var all = new Dictionary<bool, List<BenchResult>> { [true] = [], [false] = [] };
        var number = 0;
        foreach (var periodic in new[] { true, false })
        {
            for (var run = 1; run <= Runs; run++)
            {
                Step(++number, Runs * 2, $"Enviar {Count} mensagens, confirmação {(periodic ? "em lote" : "uma a uma")} (repetição {run} de {Runs})");
                await using var bus = broker.CreateBus(env, new BusSpec($"bench-{number}") { PeriodicAck = periodic });
                all[periodic].Add(await Bench.RunAsync(broker, env, bus, "lab.bench", Count, 200, 100, TimeSpan.FromSeconds(120), ct));
            }
        }

        static double Median(IEnumerable<double> values) => values.Order().ElementAt(Runs / 2);
        var batch = all[true];
        var single = all[false];
        var missing = all.Values.SelectMany(v => v).Sum(r => r.Count - r.Received);
        return Result("Desempenho",
            $"A confirmar em lote: {N(Median(batch.Select(r => r.ConsumePerSecond)), "N0")} mensagens por segundo. A confirmar uma a uma: {N(Median(single.Select(r => r.ConsumePerSecond)), "N0")}. Em falta: {missing}.",
            missing == 0, $"{Count} mensagens de 200 bytes, 100 envios em paralelo, mediana de {Runs} repetições",
            new Metric("debito_lote", "Mensagens por segundo (lote)", Math.Round(Median(batch.Select(r => r.ConsumePerSecond))), "msg/s", "Quantas são processadas por segundo, a confirmar em grupos. Mais é melhor."),
            new Metric("debito_uma", "Mensagens por segundo (uma a uma)", Math.Round(Median(single.Select(r => r.ConsumePerSecond))), "msg/s", "O mesmo, a confirmar cada mensagem. As duas plataformas não confirmam da mesma forma."),
            new Metric("carga_p50", "Atraso típico em carga", Math.Round(Median(batch.Select(r => r.P50)), 1), "ms", "Metade das mensagens demorou menos do que isto (confirmação em lote)."),
            new Metric("carga_p99", "Atraso em carga (99%)", Math.Round(Median(batch.Select(r => r.P99)), 1), "ms", "99 em cada 100 demoraram menos do que isto. É o que mostra os piores casos."));
    }

    // ------------------------------------------------------------------ extra

    private async Task<ScenarioResult?> RewindAsync(CancellationToken ct)
    {
        var mode = native.Info.Modes[broker.HasPartitions ? 0 : 3].Id;
        Step(1, 3, "Ligar duas cópias e enviar 60 mensagens");
        await native.StartAsync(lab.Env, mode);
        await Task.Delay(broker.HasPartitions ? 8000 : 2000, ct);
        await native.SendAsync(60);
        await WaitAsync(() => native.Snapshot(lab.Env).Received >= 60, 30, ct);
        Step(2, 3, "Voltar atrás 60 segundos");
        await Task.Delay(2000, ct);
        await native.RewindAsync(60);
        Step(3, 3, "Ver as mensagens a serem lidas outra vez");
        await WaitAsync(() => native.Snapshot(lab.Env).Received >= 120, 30, ct);
        var s = native.Snapshot(lab.Env);
        return Result("Voltar a ler o histórico", $"{s.Distinct} mensagens diferentes; {s.Repeated} foram lidas uma segunda vez.",
            s.Repeated > 0, "2 cópias, 60 mensagens");
    }

    private async Task<ScenarioResult?> DelayedAsync(CancellationToken ct)
    {
        if (broker.HasPartitions) throw new InvalidOperationException("O Kafka não tem entrega adiada de origem.");
        Step(1, 2, "Ligar duas cópias em modo Shared");
        await native.StartAsync(lab.Env, "shared");
        await Task.Delay(2000, ct);
        Step(2, 2, "Enviar uma mensagem para só ser entregue daqui a 10 segundos");
        var clock = Stopwatch.StartNew();
        await native.SendDelayedAsync(10);
        await WaitAsync(() => native.Snapshot(lab.Env).Received >= 1, 30, ct);
        var arrived = native.Snapshot(lab.Env).Received >= 1;
        return Result("Entrega adiada",
            arrived ? $"Pedida para daqui a 10 s, chegou ao fim de {N(clock.Elapsed.TotalSeconds, "0.0")} s." : "A mensagem não chegou em 30 s.",
            arrived, "modo Shared");
    }
}
