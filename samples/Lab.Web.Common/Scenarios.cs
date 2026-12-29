using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

namespace Lab.Messaging.Web;

public sealed record RunState(string Id, string Env, bool Running, string Step, int StepNumber, int Steps, ScenarioResult? Result, string? Error, Scene Scene);

/// <summary>Os seis cenários da apresentação (e dois extra). Um de cada vez, do princípio ao fim.</summary>
public sealed class Scenarios(ILabBroker broker, NativeLab native, Hub hub) : IAsyncDisposable
{
    private const string StateTopic = "lab.maquinas.estado";
    private const string RecipeTopic = "lab.receitas.pedido";
    private const string Inbox = "lab.inbox";
    private static readonly CultureInfo Pt = CultureInfo.GetCultureInfo("pt-PT");
    private static readonly string[] Machines = ["WB-07", "DA-01", "TST-02", "WB-08", "DA-02", "TST-03", "WB-09", "DA-03", "TST-04", "WB-10", "DA-04", "TST-05"];

    private CancellationTokenSource? _cts;
    private Task _task = Task.CompletedTask;
    private string _id = "";
    private volatile string _step = "";
    private int _stepNumber, _steps, _next;
    private ScenarioResult? _result;
    private string? _error;
    private ILabBus? _publisher;

    public string Env { get; private set; } = broker.Environments.Contains("Teste") ? "Teste" : broker.Environments[0];
    public bool Busy => !_task.IsCompleted;

    public async Task SetEnvAsync(string env)
    {
        if (!broker.Environments.Contains(env)) throw new InvalidOperationException($"Ambiente desconhecido: {env}");
        await CleanAsync();
        Env = env;
    }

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
    }

    public async Task CleanAsync()
    {
        await StopAsync();
        await native.StopAsync();
        native.Observer = null;
        await hub.ResetAsync(Env);
        if (_publisher is not null) await _publisher.DisposeAsync();
        _publisher = null;
        _id = "";
        _result = null;
        _error = null;
        _step = "";
        _next = 0;
    }

    public RunState State() => new(_id, Env, Busy, _step, _stepNumber, _steps, _result, _error, hub.Snapshot(NativeScene()));

    private Scene? NativeScene()
    {
        var reading = native.Snapshot(Env);
        if (!reading.Running) return null;
        var lanes = broker.HasPartitions ? new[] { "partição 0", "partição 1", "partição 2" } : [];
        return new Scene("24 máquinas", reading.Sent, broker.HasPartitions ? "Kafka: topic com 3 partições" : $"Pulsar: subscrição {reading.Mode}",
            lanes, broker.HasPartitions ? native.LaneCounts : [],
            reading.Consumers.Select(c => new Actor(c.Name, "cópias", c.Status == "em espera" ? "em espera" : c.Status == "parado" ? "parado" : c.Status,
                c.Assignment, c.Count, c.Last.Take(4).ToArray())).ToArray(), 0, [], []);
    }

    // ------------------------------------------------------------------ auxiliares

    private void Step(int number, int total, string text)
    {
        _stepNumber = number;
        _steps = total;
        _step = text;
        hub.Say($"— {text}");
    }

    private static async Task WaitAsync(Func<bool> condition, int seconds, CancellationToken ct)
    {
        var clock = Stopwatch.StartNew();
        while (!condition() && clock.Elapsed.TotalSeconds < seconds) await Task.Delay(100, ct);
    }

    private async Task PrepareAsync()
    {
        List<string> topics = [StateTopic, RecipeTopic, StateTopic + Delivery.DeadLetterSuffix, RecipeTopic + Delivery.DeadLetterSuffix];
        if (broker.HasPartitions) topics.Add(Inbox);
        await broker.EnsureAsync(Env, topics);
    }

    private async Task FreshAsync(string topic, params string[] groups)
    {
        foreach (var group in groups) hub.Groups[group] = await broker.FreshGroupAsync(Env, topic, group);
    }

    private ILabBus Publisher() => _publisher ??= broker.CreateBus(Env, new BusSpec("publicador"));

    private static int LaneOf(string key)
    {
        // A mesma conta que o produtor Kafka faz (CRC32 da chave) para escolher a partição.
        var crc = 0xFFFFFFFFu;
        foreach (var b in System.Text.Encoding.UTF8.GetBytes(key))
        {
            crc ^= b;
            for (var i = 0; i < 8; i++) crc = (crc & 1) != 0 ? (crc >> 1) ^ 0xEDB88320u : crc >> 1;
        }

        return (int)(~crc % 3);
    }

    private async Task<string> PublishAsync(string? text = null, string? key = null, CancellationToken ct = default)
    {
        var n = Interlocked.Increment(ref _next);
        key ??= Machines[(n - 1) % Machines.Length];
        var body = $"{key} #{n} {text ?? (n % 5 == 0 ? "Parado" : "A produzir")}";
        await Publisher().PublishAsync(StateTopic, body, key, ct);
        hub.Published(key, broker.HasPartitions ? LaneOf(key) : -1);
        return body;
    }

    private async Task ReadyAsync(int seconds, CancellationToken ct)
    {
        await WaitAsync(() => hub.Members.All(m => m.Status != "a ligar"), seconds, ct);
        if (broker.HasPartitions)
        {
            await Task.Delay(3500, ct); // tempo para o grupo repartir as partições
            await WaitAsync(() => hub.Members.GroupBy(m => m.Group).All(g => g.Sum(m => m.Partitions.Length) == 3), 30, ct);
        }
        else
        {
            await Task.Delay(1000, ct);
        }

        if (hub.Members.Any(m => m.Status != "ativo"))
            throw new InvalidOperationException("Um consumidor não conseguiu arrancar. O broker está ligado?");
    }

    private ScenarioResult Result(string title, string headline, bool good, string conditions, params Metric[] metrics)
        => new(_id, title, headline, good, metrics,
            $"{broker.Name} · ambiente {Env} · {conditions}", DateTimeOffset.Now);

    private static string N(double value, string format = "0") => value.ToString(format, Pt);

    private static double Percentile(IEnumerable<double> values, double q)
    {
        var sorted = values.Order().ToArray();
        return sorted.Length == 0 ? 0 : Math.Round(sorted[Math.Max(0, (int)Math.Ceiling(q * sorted.Length) - 1)], 1);
    }

    private static Metric Lost(long lost) => new("perdidas", "Mensagens perdidas", lost, "",
        "Enviadas que nunca foram processadas nem guardadas na fila de erros.");

    // ------------------------------------------------------------------ cenários

    private async Task<ScenarioResult?> PubSubAsync(CancellationToken ct)
    {
        const int Total = 30;
        await PrepareAsync();
        var sentAt = new ConcurrentDictionary<string, long>();
        var got = new ConcurrentDictionary<string, ConcurrentDictionary<string, bool>>();
        var delays = new ConcurrentBag<double>();
        hub.OnLine = (member, line) =>
        {
            if (line.T != "msg" || line.Body is null || !sentAt.TryGetValue(line.Body, out var start)) return;
            delays.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            got.GetOrAdd(member.Group, _ => new()).TryAdd(line.Body, true);
        };
        await FreshAsync(StateTopic, "painel", "qualidade");
        Step(1, 3, "Arrancar duas cópias do Painel e um programa de Qualidade");
        hub.Start("Painel-", "painel", StateTopic);
        hub.Start("Painel-", "painel", StateTopic);
        hub.Start("Qualidade-", "qualidade", StateTopic);
        await ReadyAsync(30, ct);
        Step(2, 3, $"As máquinas enviam {Total} mensagens");
        for (var i = 0; i < Total; i++)
        {
            var n = _next + 1;
            var body = $"{Machines[(n - 1) % Machines.Length]} #{n} {(n % 5 == 0 ? "Parado" : "A produzir")}";
            sentAt[body] = Stopwatch.GetTimestamp();
            await PublishAsync(ct: ct);
            await Task.Delay(250, ct);
        }

        Step(3, 3, "Contar o que chegou a cada aplicação");
        int Count(string g) => got.TryGetValue(g, out var set) ? set.Count : 0;
        await WaitAsync(() => Count("painel") >= Total && Count("qualidade") >= Total, 20, ct);
        var split = string.Join(" e ", hub.Members.Where(m => m.Group == "painel").Select(m => m.Count));
        var lost = Total - Count("painel") + Total - Count("qualidade");
        return Result("Publish/subscribe",
            $"{Total} mensagens enviadas. A Qualidade recebeu {Count("qualidade")}. O Painel recebeu {Count("painel")}, repartidas pelas duas cópias ({split}).",
            lost == 0, $"3 programas, {Total} mensagens",
            Lost(lost),
            new Metric("atraso_pub", "Atraso típico de entrega", Percentile(delays, 0.5), "ms",
                "Metade chegou em menos do que isto, do envio até ao programa que a processa."));
    }

    private async Task<ScenarioResult?> RequestReplyAsync(CancellationToken ct)
    {
        await PrepareAsync();
        await hub.ResetAsync(Env, "Equipamento");
        hub.OnLine = (_, line) => { };
        await FreshAsync(RecipeTopic, "receitas");
        Step(1, 2, "Arrancar dois serviços de receitas");
        hub.Start("Receitas-", "receitas", RecipeTopic, respond: true);
        hub.Start("Receitas-", "receitas", RecipeTopic, respond: true);
        await ReadyAsync(30, ct);
        await using var app = broker.CreateBus(Env, new BusSpec("equipamento"));
        // Os primeiros pedidos abrem ligações e são muito mais lentos: ficam fora das medidas.
        for (var i = 0; i < 6; i++)
        {
            try { await app.RequestAsync(RecipeTopic, $"aquecimento {i}", TimeSpan.FromSeconds(10), $"A{i}", ct); }
            catch (RequestTimeoutException) { }
        }

        Step(2, 2, "O equipamento faz 20 pedidos; cada 5.º é inválido");
        var times = new List<double>();
        int ok = 0, errors = 0, timeouts = 0;
        for (var i = 1; i <= 20; i++)
        {
            var lot = $"L{4700 + i}";
            var body = i % 5 == 0 ? $"{lot} INVALIDO" : lot;
            hub.Published(lot, broker.HasPartitions ? LaneOf(lot) : -1);
            var clock = Stopwatch.StartNew();
            try
            {
                var reply = await app.RequestAsync(RecipeTopic, body, TimeSpan.FromSeconds(5), lot, ct);
                clock.Stop();
                times.Add(clock.Elapsed.TotalMilliseconds);
                if (reply.IsOk) ok++; else errors++;
                hub.Event(reply.IsOk ? "reply" : "fail", "broker", "src", lot);
                hub.Say($"pedido {body}: {reply.Body} em {N(clock.Elapsed.TotalMilliseconds)} ms");
            }
            catch (RequestTimeoutException)
            {
                timeouts++;
                hub.Say($"pedido {body}: sem resposta em 5 s");
            }

            await Task.Delay(400, ct);
        }

        return Result("Pedido-resposta",
            $"20 pedidos: {ok} com resposta, {errors} devolveram erro (os inválidos) e {timeouts} ficaram sem resposta.",
            timeouts == 0 && ok > 0, "2 serviços, 20 pedidos (após 6 de aquecimento), limite 5 s",
            new Metric("pedido_p50", "Tempo típico de resposta", Percentile(times, 0.5), "ms", "Metade dos pedidos teve resposta em menos do que isto."),
            new Metric("pedido_p95", "Tempo de resposta (95%)", Percentile(times, 0.95), "ms", "95 em cada 100 tiveram resposta em menos do que isto."),
            new Metric("sem_resposta", "Pedidos sem resposta", timeouts, "", "Passaram o tempo limite."));
    }

    /// <summary>A mesma prova duas vezes: um programa que rebenta, e um que bloqueia sem fechar a ligação.</summary>
    private async Task<ScenarioResult?> CrashAsync(CancellationToken ct)
    {
        await PrepareAsync();
        var metrics = new List<Metric>();
        var summary = new List<string>();
        long totalLost = 0, totalRepeated = 0;
        var round = 0;
        foreach (var (freeze, label) in new[] { (false, "rebenta"), (true, "bloqueia") })
        {
            await hub.ResetAsync(Env);
            await FreshAsync(StateTopic, "painel");
            var processed = new ConcurrentDictionary<string, int>();
            var sent = new ConcurrentDictionary<string, bool>();
            var ownerKeys = new HashSet<string>();
            Hub.Member? victim = null;
            long killedAt = 0;
            double? recovery = null;
            hub.OnLine = (member, line) =>
            {
                if (line.T != "msg" || line.Body is null || !sent.ContainsKey(line.Body)) return;
                processed.AddOrUpdate(line.Body, 1, (_, v) => v + 1);
                // Mesma medida nas duas plataformas: até outro programa tratar uma máquina que era da vítima.
                if (killedAt != 0 && recovery is null && member != victim && line.Key is not null && ownerKeys.Contains(line.Key))
                {
                    recovery = Stopwatch.GetElapsedTime(killedAt).TotalSeconds;
                    hub.Say($"{member.Name} assumiu {line.Key} ao fim de {N(recovery.Value, "0.0")} s");
                }
            };

            Step(++round * 3 - 2, 6, $"Programa que {label}: arrancar duas cópias do Painel e começar a enviar");
            hub.Start("Painel-", "painel", StateTopic);
            hub.Start("Painel-", "painel", StateTopic);
            await ReadyAsync(30, ct);

            using var publishing = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var publisher = Task.Run(async () =>
            {
                try
                {
                    while (!publishing.IsCancellationRequested)
                    {
                        var n = _next + 1;
                        sent[$"{Machines[(n - 1) % Machines.Length]} #{n} {(n % 5 == 0 ? "Parado" : "A produzir")}"] = true;
                        await PublishAsync(ct: publishing.Token);
                        await Task.Delay(150, publishing.Token);
                    }
                }
                catch (OperationCanceledException) { }
            }, CancellationToken.None);

            try
            {
                await Task.Delay(8000, ct);
                victim = hub.Members.OrderByDescending(m => m.Count).First();
                Step(round * 3 - 1, 6, freeze ? $"{victim.Name} bloqueia: continua ligado mas não faz nada" : $"{victim.Name} rebenta: o processo é morto");
                lock (ownerKeys) ownerKeys.UnionWith(victim.Keys);
                killedAt = Stopwatch.GetTimestamp();
                if (freeze) hub.Freeze(victim); else hub.Kill(victim);
                await WaitAsync(() => recovery is not null, 120, ct);
                await Task.Delay(4000, ct);
            }
            finally
            {
                publishing.Cancel();
                await publisher;
            }

            Step(round * 3, 6, "Parar o envio e contar o que chegou");
            await WaitAsync(() => sent.Keys.All(processed.ContainsKey), 30, ct);
            var lost = sent.Keys.Count(k => !processed.ContainsKey(k));
            var repeated = processed.Values.Sum(v => v - 1);
            totalLost += lost;
            totalRepeated += repeated;
            var key = freeze ? "bloqueia" : "rebenta";
            if (recovery is { } seconds)
            {
                metrics.Add(new($"recuperacao_{key}", $"Recuperação: programa que {label}", Math.Round(seconds, 1), "s",
                    "Desde a falha até outra cópia tratar uma máquina que era da que falhou."));
                summary.Add($"quando {label}, a outra cópia assume em {N(seconds, "0.0")} s");
            }
            else
            {
                summary.Add($"quando {label}, ninguém assumiu em 120 s");
            }

            metrics.Add(new($"repetidas_{key}", $"Repetidas: programa que {label}", repeated, "",
                "Processadas duas vezes, porque não chegaram a ser confirmadas."));
            if (round == 1) await Task.Delay(2500, ct);
        }

        metrics.Insert(0, Lost(totalLost));
        var text = string.Join("; ", summary);
        return Result("Uma cópia da aplicação falha",
            $"{char.ToUpper(text[0])}{text[1..]}. Perdidas: {totalLost}. Repetidas: {totalRepeated}.", totalLost == 0,
            broker.HasPartitions ? "2 programas, confirmação a cada 5 s, session.timeout 10 s (omissão: 45 s)"
                                 : "2 programas, confirmação por mensagem, keep-alive por omissão", [.. metrics]);
    }

    private async Task<ScenarioResult?> FailureAsync(CancellationToken ct)
    {
        await PrepareAsync();
        var processed = new ConcurrentDictionary<string, long>();
        long started = 0, attempts = 0, dead = 0;
        hub.OnLine = (_, line) =>
        {
            if (line.T == "msg" && line.Body is not null) processed.TryAdd(line.Body, Stopwatch.GetTimestamp());
            if (line.T == "fail") Interlocked.Increment(ref attempts);
            if (line.T == "dlq") Interlocked.Increment(ref dead);
        };
        await FreshAsync(StateTopic, "painel");
        Step(1, 3, "Arrancar o Painel");
        hub.Start("Painel-", "painel", StateTopic);
        await ReadyAsync(30, ct);
        Step(2, 3, "Chega uma mensagem que dá erro, seguida de outras boas");
        // Mesma máquina ou da mesma partição, para se ver se as seguintes ficam à espera.
        var same = Machines.Where(m => LaneOf(m) == LaneOf(Machines[0])).ToArray();
        await PublishAsync("AVARIA", Machines[0], ct);
        started = Stopwatch.GetTimestamp();
        var after = new List<string>();
        for (var i = 0; i < 6; i++)
        {
            after.Add(await PublishAsync(key: same[(i + 1) % same.Length], ct: ct));
            await Task.Delay(150, ct);
        }

        Step(3, 3, "Ver as tentativas, a fila de erros e as mensagens seguintes");
        await WaitAsync(() => Interlocked.Read(ref dead) >= 1 && after.All(processed.ContainsKey), 40, ct);
        var good = after.Count(processed.ContainsKey);
        var wait = after.Where(processed.ContainsKey)
            .Select(b => Stopwatch.GetElapsedTime(started, processed[b]).TotalSeconds).DefaultIfEmpty(0).Max();
        var blocked = wait > 2;
        return Result("Erro a processar",
            $"Tentada {attempts} vezes e guardada na fila de erros. As 6 mensagens seguintes {(blocked ? $"ficaram à espera {N(wait, "0.0")} s" : "foram processadas entretanto, sem esperar")}. Processadas: {good} de 6.",
            dead == 1 && good == 6, "1 programa, 3 tentativas com 1,5 s de intervalo",
            Lost(6 - good),
            new Metric("fila_erros", "Guardadas na fila de erros", dead, "", "Ficam à espera de alguém as analisar."),
            new Metric("espera_erro", "Espera das mensagens seguintes", Math.Round(wait, 1), "s", "Quanto tempo a mensagem má atrasou as que vinham atrás."));
    }

    private void Observe()
        => native.Observer = (type, consumer, key) =>
        {
            var lane = broker.HasPartitions ? LaneOf(key) : -1;
            if (type == "send") hub.Event("send", "src", lane >= 0 ? $"lane-{lane}" : "broker", key);
            else hub.Event(type, lane >= 0 ? $"lane-{lane}" : "broker", consumer, key);
        };

    private async Task<ScenarioResult?> ScaleAsync(CancellationToken ct)
    {
        const int Total = 300;
        var runs = broker.HasPartitions
            ? new[] { ("range", 2), ("range", 6) }
            : [("shared", 2), ("shared", 6), ("keyshared", 6)];
        var measured = new List<(double Seconds, long OutOfOrder, int Working, long Heaviest)>();
        Observe();

        foreach (var (mode, copies) in runs)
        {
            var label = native.Info.Modes.First(m => m.Id == mode).Label;
            Step(measured.Count + 1, runs.Length, $"{copies} cópias em modo {label}: processar {Total} mensagens");
            await native.StartAsync(Env, mode);
            for (var i = 2; i < copies; i++) await native.AddAsync();
            await Task.Delay(broker.HasPartitions ? 8000 : 2000, ct);

            var clock = Stopwatch.StartNew();
            await native.SendAsync(Total);
            await WaitAsync(() => native.Snapshot(Env).Received >= Total, 90, ct);
            var seconds = clock.Elapsed.TotalSeconds;
            var s = native.Snapshot(Env);
            if (s.Received < Total) throw new InvalidOperationException($"Só foram processadas {s.Received} de {Total} mensagens.");
            measured.Add((seconds, s.OutOfOrder, s.Consumers.Count(c => c.Count > 0), broker.HasPartitions ? native.LaneCounts.Max() : 0));
            await Task.Delay(3000, ct); // tempo para ver o desenho
        }

        var (two, six) = (measured[0], measured[1]);
        var headline = $"Com 2 cópias: {N(two.Seconds, "0.0")} s. Com 6 cópias: {N(six.Seconds, "0.0")} s, e {six.Working} delas trabalharam.";
        headline += broker.HasPartitions
            ? $" A partição mais carregada recebeu {six.Heaviest} das {Total}: é ela que marca o tempo."
            : $" Em Shared chegaram {six.OutOfOrder} fora de ordem; em Key_Shared, {measured[2].OutOfOrder}.";
        List<Metric> metrics =
        [
            new("tempo_2", "Tempo com 2 cópias", Math.Round(two.Seconds, 1), "s", $"{Total} mensagens, cada uma com 5 a 40 ms de trabalho simulado."),
            new("tempo_6", "Tempo com 6 cópias", Math.Round(six.Seconds, 1), "s", "O mesmo trabalho com o triplo das cópias."),
            new("a_trabalhar", "Cópias que trabalharam (de 6)", six.Working, "", "Processaram pelo menos uma mensagem."),
            new("fora_ordem", "Fora de ordem (modo mais rápido)", six.OutOfOrder, "", "Mensagens de uma máquina tratadas depois de outra mais recente dela."),
        ];
        if (!broker.HasPartitions)
            metrics.Add(new("fora_ordem_chave", "Fora de ordem em Key_Shared", measured[2].OutOfOrder, "", "Cada máquina entregue sempre à mesma cópia."));

        return Result("Mais cópias a ler", headline, true,
            $"{(broker.HasPartitions ? "3 partições" : "sem partições")}, {Total} mensagens, 24 máquinas", [.. metrics]);
    }

    private async Task<ScenarioResult?> PerformanceAsync(CancellationToken ct)
    {
        const int Count = 50_000, Runs = 3;
        var results = new List<BenchResult>();
        for (var run = 0; run <= Runs; run++)
        {
            Step(run + 1, Runs + 1, run == 0 ? "Aquecimento (não conta)" : $"Enviar e processar {N(Count, "N0")} mensagens (repetição {run} de {Runs})");
            // Cada plataforma com a confirmação habitual: Kafka em lote a cada 5 s, Pulsar por mensagem sem esperar.
            await using var bus = broker.CreateBus(Env, new BusSpec($"carga-{run}") { PeriodicAck = broker.HasPartitions });
            hub.Say($"a enviar {N(run == 0 ? 5000 : Count, "N0")} mensagens de 200 bytes");
            for (var i = 0; i < 12; i++) hub.Event("send", "src", broker.HasPartitions ? $"lane-{i % 3}" : "broker");
            var result = await Bench.RunAsync(broker, Env, bus, "lab.bench", run == 0 ? 5000 : Count, 200, 100, TimeSpan.FromSeconds(180), ct);
            hub.Say($"{N(result.ConsumePerSecond, "N0")} mensagens por segundo, atraso típico {N(result.P50, "0.0")} ms");
            if (run > 0) results.Add(result);
        }

        static double Median(IEnumerable<double> values) => values.Order().ElementAt(Runs / 2);
        var rates = results.Select(r => r.ConsumePerSecond).ToArray();
        var missing = results.Sum(r => r.Count - r.Received);
        return Result("Desempenho",
            $"{N(Median(rates), "N0")} mensagens por segundo (entre {N(rates.Min(), "N0")} e {N(rates.Max(), "N0")} nas {Runs} repetições). Em falta: {missing}.",
            missing == 0, $"{N(Count, "N0")} mensagens de 200 bytes, 1 produtor, 1 consumidor, {Runs} repetições, confirmação habitual de cada plataforma",
            new Metric("debito", "Mensagens por segundo", Math.Round(Median(rates)), "msg/s", "Valor do meio das repetições. Mais é melhor."),
            new Metric("carga_p50", "Atraso típico em carga", Math.Round(Median(results.Select(r => r.P50)), 1), "ms", "Metade das mensagens demorou menos do que isto."),
            new Metric("carga_p99", "Atraso em carga (99%)", Math.Round(Median(results.Select(r => r.P99)), 1), "ms", "99 em cada 100 demoraram menos. Mostra os piores casos."));
    }

    // ------------------------------------------------------------------ extra

    private async Task<ScenarioResult?> RewindAsync(CancellationToken ct)
    {
        var mode = broker.HasPartitions ? "range" : "keyshared";
        Observe();
        Step(1, 3, "Ligar duas cópias e enviar 60 mensagens");
        await native.StartAsync(Env, mode);
        await Task.Delay(broker.HasPartitions ? 8000 : 2000, ct);
        await native.SendAsync(60);
        await WaitAsync(() => native.Snapshot(Env).Received >= 60, 30, ct);
        Step(2, 3, "Voltar atrás 60 segundos");
        await Task.Delay(2000, ct);
        await native.RewindAsync(60);
        Step(3, 3, "Ver as mensagens a serem lidas outra vez");
        await WaitAsync(() => native.Snapshot(Env).Received >= 120, 30, ct);
        var s = native.Snapshot(Env);
        return Result("Voltar a ler o histórico", $"{s.Distinct} mensagens diferentes; {s.Repeated} foram lidas uma segunda vez.",
            s.Repeated > 0, "2 cópias, 60 mensagens");
    }

    private async Task<ScenarioResult?> DelayedAsync(CancellationToken ct)
    {
        if (broker.HasPartitions) throw new InvalidOperationException("O Kafka não tem entrega adiada de origem.");
        Observe();
        Step(1, 2, "Ligar duas cópias em modo Shared");
        await native.StartAsync(Env, "shared");
        await Task.Delay(2000, ct);
        Step(2, 2, "Enviar uma mensagem para só ser entregue daqui a 10 segundos");
        var clock = Stopwatch.StartNew();
        await native.SendDelayedAsync(10);
        await WaitAsync(() => native.Snapshot(Env).Received >= 1, 30, ct);
        var arrived = native.Snapshot(Env).Received >= 1;
        return Result("Entrega adiada",
            arrived ? $"Pedida para daqui a 10 s, chegou ao fim de {N(clock.Elapsed.TotalSeconds, "0.0")} s." : "A mensagem não chegou em 30 s.",
            arrived, "modo Shared");
    }

    // ------------------------------------------------------------------ à mão (depois de um cenário 1 a 4)

    public async Task ManualAsync(string action, string? name)
    {
        if (Busy) throw new InvalidOperationException("O cenário ainda está a correr.");
        var members = hub.Members;
        if (members.Length == 0) throw new InvalidOperationException("Execute primeiro o cenário.");
        var target = members.FirstOrDefault(m => m.Name == name);
        switch (action)
        {
            case "send":
                for (var i = 0; i < 10; i++) { await PublishAsync(); await Task.Delay(100); }
                break;
            case "add":
                if (members.Count(m => m.Alive) >= 6) throw new InvalidOperationException("Máximo de 6 programas.");
                var model = members[0];
                hub.Start(model.Label, model.Group, model.Group == "receitas" ? RecipeTopic : StateTopic, model.Group == "receitas");
                break;
            case "kill" when target is not null:
                hub.Kill(target);
                break;
            case "leave" when target is not null:
                await hub.StopAsync(target);
                hub.Say($"{target.Name} saiu de forma ordenada");
                break;
            default:
                throw new InvalidOperationException("Ação desconhecida.");
        }
    }

    public async ValueTask DisposeAsync() => await CleanAsync();
}
