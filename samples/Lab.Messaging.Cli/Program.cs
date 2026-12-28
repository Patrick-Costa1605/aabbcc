using System.Diagnostics;
using System.Globalization;
using Lab.Messaging;
using Lab.Messaging.Kafka;
using Microsoft.Extensions.Configuration;

// Lab.Messaging.Cli: corre um papel de cada vez (publicar, subscrever, pedir, responder) num dos ambientes.
// Exemplo: dotnet run -- respond --env Producao --name R1

Console.OutputEncoding = System.Text.Encoding.UTF8; // acentos corretos na consola

if (args.Length == 0 || args[0].StartsWith('-'))
{
    Usage();
    return 1;
}

var command = args[0].ToLowerInvariant();
var config = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false)
    .AddCommandLine(args.Skip(1).ToArray())
    .Build();

var env = config["env"] ?? "Teste";
var bootstrap = config[$"Environments:{env}:BootstrapServers"];
if (bootstrap is null)
{
    Console.Error.WriteLine($"Ambiente desconhecido: '{env}'. Use --env Teste ou --env Producao.");
    return 1;
}

var name = config["name"] ?? $"{command}-{Environment.ProcessId}";
var inbox = config["Lab:InboxTopic"] ?? "lab.inbox";
var stateSubject = config["Lab:StateSubject"] ?? "lab.maquinas.estado";
var recipeSubject = config["Lab:RecipeSubject"] ?? "lab.receitas.pedido";
var partitions = Int("Lab:Partitions", 3);
var keys = (config["Lab:Keys"] ?? "WB-07,DA-01,TST-02").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

Banner();

if (command == "setup")
{
    var created = await KafkaTopics.EnsureAsync(bootstrap, [(stateSubject, partitions), (recipeSubject, partitions), (inbox, partitions)]);
    Console.WriteLine(created.Count == 0 ? "Todos os topics já existiam." : $"Criados: {string.Join(", ", created)}");
    foreach (var (topic, count) in KafkaTopics.Describe(bootstrap, [stateSubject, recipeSubject, inbox]))
    {
        Console.WriteLine($"  {topic,-24} {count} partições");
    }

    return 0;
}

// Único ponto que conhece o Kafka. O resto do programa só usa IMessageBus.
await using IMessageBus bus = new KafkaMessageBus(new KafkaBusOptions
{
    BootstrapServers = bootstrap,
    InboxTopic = inbox,
    InstanceName = name,
    StartFromEarliest = config["from"] == "inicio",
    Log = message => Write(ConsoleColor.DarkGray, $"  {message}"),
});

try
{
    switch (command)
    {
        case "publish":
            await PublishAsync(config["subject"] ?? stateSubject);
            break;
        case "subscribe":
            await SubscribeAsync(config["subject"] ?? stateSubject, config["group"] ?? "painel");
            break;
        case "respond":
            await RespondAsync(config["subject"] ?? recipeSubject, config["group"] ?? "receitas");
            break;
        case "request":
            await RequestAsync(config["subject"] ?? recipeSubject);
            break;
        default:
            Usage();
            return 1;
    }
}
catch (OperationCanceledException) when (cts.IsCancellationRequested)
{
    // Ctrl+C
}

Write(ConsoleColor.DarkGray, "A terminar...");
return 0;

// ---------------------------------------------------------------------------------------------

async Task PublishAsync(string subject)
{
    var count = Int("count", 0);          // 0 = sem fim
    var interval = Int("interval", 1000);
    string[] states = ["A produzir", "A produzir", "Parado", "A produzir", "Em manutenção"];
    var seq = new Dictionary<string, int>();
    Console.WriteLine($"A publicar em '{subject}' a cada {interval} ms. Ctrl+C para parar.");

    for (var i = 0; count == 0 || i < count; i++)
    {
        var key = keys[i % keys.Length];
        var n = seq[key] = seq.GetValueOrDefault(key) + 1;
        var body = $"{key} #{n} {states[n % states.Length]}";
        try
        {
            await bus.PublishAsync(subject, body, key, cts.Token);
            Console.WriteLine($"{Now()} enviado  {body}");
        }
        catch (Confluent.Kafka.KafkaException ex)
        {
            Write(ConsoleColor.Red, $"{Now()} FALHOU   {body}: {ex.Error.Reason}");
        }

        await Task.Delay(interval, cts.Token);
    }
}

async Task SubscribeAsync(string subject, string group)
{
    Console.WriteLine($"A subscrever '{subject}' no grupo '{group}'. Ctrl+C para parar.");
    await using var subscription = bus.Subscribe(subject, group, (message, _) =>
    {
        Console.WriteLine($"{Now()} recebido {message.Body,-32} {message.Source}");
        return Task.CompletedTask;
    });
    await WaitForCtrlC();
}

async Task RespondAsync(string subject, string group)
{
    var delay = Int("delay", 0); // simula quem responde devagar
    Console.WriteLine($"A responder a '{subject}' no grupo '{group}'{(delay > 0 ? $", com {delay} ms de atraso" : "")}. Ctrl+C para parar.");
    await using var subscription = bus.Respond(subject, group, async (request, ct) =>
    {
        if (delay > 0)
        {
            await Task.Delay(delay, ct);
        }

        var from = request.Header(MessageHeaders.Sender) ?? "?";
        if (request.Body.Contains("INVALIDO", StringComparison.OrdinalIgnoreCase))
        {
            Write(ConsoleColor.Yellow, $"{Now()} pedido   {request.Body,-20} de {from,-10} -> ERRO       {request.Source}");
            throw new InvalidOperationException($"Lote inválido: {request.Body}");
        }

        var recipe = $"RCP-{request.Body.Sum(c => c) % 900 + 100:000}";
        Console.WriteLine($"{Now()} pedido   {request.Body,-20} de {from,-10} -> {recipe,-10} {request.Source}");
        return Reply.Ok($"{request.Body}: receita {recipe}");
    });
    await WaitForCtrlC();
}

async Task RequestAsync(string subject)
{
    var count = Int("count", 10);           // 0 = sem fim
    var interval = Int("interval", 1000);
    var timeout = TimeSpan.FromMilliseconds(Int("timeout", 5000));
    var invalidEvery = Int("invalid-every", 0); // ex.: 4 = cada 4.º pedido é inválido
    int ok = 0, errors = 0, timeouts = 0;
    Console.WriteLine($"A enviar pedidos para '{subject}' (tempo limite {timeout.TotalMilliseconds:0} ms). Ctrl+C para parar.");

    try
    {
        for (var i = 1; count == 0 || i <= count; i++)
        {
            var lot = $"L{4700 + i}";
            var body = invalidEvery > 0 && i % invalidEvery == 0 ? $"{lot} INVALIDO" : lot;
            var watch = Stopwatch.StartNew();
            try
            {
                var reply = await bus.RequestAsync(subject, body, timeout, lot, cts.Token);
                if (reply.IsOk)
                {
                    ok++;
                    Console.WriteLine($"{Now()} {body,-16} OK     {watch.ElapsedMilliseconds,5} ms  {reply.Body}");
                }
                else
                {
                    errors++;
                    Write(ConsoleColor.Yellow, $"{Now()} {body,-16} ERRO   {watch.ElapsedMilliseconds,5} ms  {reply.Body}");
                }
            }
            catch (RequestTimeoutException ex)
            {
                timeouts++;
                Write(ConsoleColor.Red, $"{Now()} {body,-16} SEM RESPOSTA {watch.ElapsedMilliseconds,5} ms  {ex.Message}");
            }
            catch (Confluent.Kafka.KafkaException ex)
            {
                errors++;
                Write(ConsoleColor.Red, $"{Now()} {body,-16} FALHOU AO ENVIAR: {ex.Error.Reason}");
            }

            await Task.Delay(interval, cts.Token);
        }
    }
    finally
    {
        Console.WriteLine($"Resumo: {ok} OK, {errors} com erro, {timeouts} sem resposta.");
    }
}

async Task WaitForCtrlC()
{
    try
    {
        await Task.Delay(Timeout.Infinite, cts.Token);
    }
    catch (OperationCanceledException)
    {
    }
}

int Int(string key, int fallback)
    => int.TryParse(config[key], NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value : fallback;

void Banner()
{
    var color = env.Equals("Producao", StringComparison.OrdinalIgnoreCase) ? ConsoleColor.Red : ConsoleColor.Cyan;
    Write(color, $"=== {env.ToUpperInvariant()} ({bootstrap})  |  {command}  |  instância {name} ===");
}

static string Now() => DateTime.Now.ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture);

static void Write(ConsoleColor color, string text)
{
    var previous = Console.ForegroundColor;
    Console.ForegroundColor = color;
    Console.WriteLine(text);
    Console.ForegroundColor = previous;
}

static void Usage()
{
    Console.WriteLine("""
        Uso: dotnet run -- <comando> [--env Teste|Producao] [opções]

          setup                               cria os topics no ambiente
          publish   [--interval 1000] [--count 0]               publica o estado das máquinas
          subscribe [--group painel]                            recebe o estado das máquinas
          respond   [--group receitas] [--delay 0]              responde a pedidos de receita
          request   [--count 10] [--interval 1000] [--timeout 5000] [--invalid-every 0]

        Opções comuns: --name <instância>  --subject <topic>  --from inicio
        """);
}
