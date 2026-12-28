using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;
using Lab.Messaging.Pulsar;
using Microsoft.Extensions.Configuration;

namespace Lab.Messaging.Web;

/// <summary>Modos de leitura do Pulsar: os quatro tipos de subscrição sobre um topic sem partições.</summary>
public sealed class PulsarNative(IConfiguration config) : NativeLab
{
    private IPulsarClient? _client;
    private IProducer<string>? _producer;

    private string Value(string key) => config[$"PulsarEnvironments:{Env}:{key}"]!;
    private string FullTopic => $"persistent://{Value("Namespace")}/{Topic}";

    public override NativeInfo Info { get; } = new("Pulsar",
        [
            new("exclusive", "Exclusive", "Só um consumidor pode estar ligado. Os outros são recusados. A ordem é a do envio."),
            new("failover", "Failover", "Um consumidor trabalha e os restantes esperam. Se o ativo sair, outro assume. A ordem mantém-se."),
            new("shared", "Shared", "Todos trabalham, sem limite de partições. As mensagens da mesma máquina podem chegar fora de ordem. É o único modo aqui com entrega adiada.", AllowsDelay: true),
            new("keyshared", "Key_Shared", "Todos trabalham e cada máquina (chave) vai sempre para o mesmo consumidor enquanto o grupo não muda."),
        ],
        "Rejeitar: só essa mensagem volta a ser entregue. As outras continuam, por isso pode chegar fora de ordem.",
        "Voltar atrás: a subscrição é reposicionada (seek) para o instante escolhido. Depende da retenção do namespace.",
        "A biblioteca DotPulsar 6.0.1 para .NET não tem, na API que consultei, confirmação negativa nem fila de erros automática: têm de ser feitas na aplicação.");

    protected override async Task OpenAsync()
    {
        await PulsarAdmin.EnsureAsync(Value("AdminUrl"), Value("Namespace"), [Topic]);
        _client = PulsarClient.Builder().ServiceUrl(new Uri(Value("ServiceUrl"))).Build();
        _producer = _client.NewProducer(Schema.String).Topic(FullTopic).Create();
    }

    protected override async Task PublishAsync(string body, string key, int? delaySeconds)
    {
        var metadata = new MessageMetadata { Key = key };
        if (delaySeconds is { } seconds) metadata.DeliverAtTimeAsDateTimeOffset = DateTimeOffset.UtcNow.AddSeconds(seconds);
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await _producer!.Send(metadata, body, limit.Token);
    }

    protected override async Task<NativeConsumer> CreateConsumerAsync(string name)
    {
        var consumer = _client!.NewConsumer(Schema.String)
            .Topic(FullTopic)
            .SubscriptionName($"lab-nativo-{Run}")
            .ConsumerName($"{name}-{Run}")
            .SubscriptionType(Mode switch
            {
                "exclusive" => SubscriptionType.Exclusive,
                "failover" => SubscriptionType.Failover,
                "shared" => SubscriptionType.Shared,
                _ => SubscriptionType.KeyShared,
            })
            .InitialPosition(SubscriptionInitialPosition.Latest)
            .MessagePrefetchCount(10)
            .Create();

        // Espera que o broker aceite antes de se enviar mensagens. Quando recusa (2.º consumidor em
        // Exclusive), o cliente DotPulsar não desiste: fica a tentar, e entra se o outro sair.
        var member = new Member(name, consumer, this);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        while (member.Status == "a ligar" && clock.Elapsed < TimeSpan.FromSeconds(3))
        {
            await Task.Delay(50);
        }

        if (member.Status == "a ligar")
        {
            member.Status = "recusado";
            member.Assignment = "o broker não aceita; o cliente volta a tentar";
            Log($"{name} recusado pelo broker");
        }

        return member;
    }

    public override async Task RewindAsync(int seconds)
    {
        var member = Consumers.OfType<Member>().FirstOrDefault(m => m.Status != "recusado")
            ?? throw new InvalidOperationException("Escolha um modo e carregue em Começar.");
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await member.Consumer.Seek(DateTimeOffset.UtcNow.AddSeconds(-Math.Clamp(seconds, 1, 3600)), limit.Token);
        Log($"voltar atrás {seconds} s");
    }

    protected override async Task CloseAsync()
    {
        if (_producer is not null) await _producer.DisposeAsync();
        if (_client is not null) await _client.DisposeAsync();

        // Apaga a subscrição desta execução: senão o broker guardava-lhe as mensagens para sempre.
        try
        {
            using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(5) };
            await http.DeleteAsync($"{Value("AdminUrl").TrimEnd('/')}/admin/v2/persistent/{Value("Namespace")}/{Topic}/subscription/lab-nativo-{Run}?force=true");
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            Log($"não foi possível apagar a subscrição: {ex.Message}");
        }

        _producer = null;
        _client = null;
    }

    private sealed class Member : NativeConsumer
    {
        public IConsumer<string> Consumer { get; }
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _loop;
        private readonly Task _watch;

        public Member(string name, IConsumer<string> consumer, NativeLab lab) : base(name)
        {
            Consumer = consumer;
            _watch = Task.Run(() => WatchAsync(lab));
            _loop = Task.Run(() => LoopAsync(lab));
        }

        private async Task WatchAsync(NativeLab lab)
        {
            var state = ConsumerState.Disconnected;
            try
            {
                while (!_cts.IsCancellationRequested)
                {
                    state = (await Consumer.State.OnStateChangeFrom(state, _cts.Token));
                    (Status, Assignment) = state switch
                    {
                        ConsumerState.Active => ("ativo", "a receber"),
                        ConsumerState.Inactive => ("em espera", "assume se o ativo sair"),
                        ConsumerState.Faulted => ("recusado", "o broker não aceitou"),
                        _ => ("a ligar", ""),
                    };
                    if (state == ConsumerState.Faulted) lab.Log($"{Name} recusado pelo broker");
                    if (state is ConsumerState.Faulted or ConsumerState.Closed) break;
                }
            }
            catch (OperationCanceledException)
            {
            }
        }

        private async Task LoopAsync(NativeLab lab)
        {
            var ct = _cts.Token;
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var message = await Consumer.Receive(ct);
                    if (await lab.HandleAsync(this, message.Value(), ct)) await Consumer.Acknowledge(message.MessageId, ct);
                    else await Consumer.RedeliverUnacknowledgedMessages([message.MessageId], ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception) when (Consumer.State.IsFinalState())
                {
                    break;
                }
                catch (Exception ex)
                {
                    lab.Log($"{Name}: {ex.Message}");
                    try { await Task.Delay(500, ct); } catch (OperationCanceledException) { break; }
                }
            }
        }

        public override async ValueTask DisposeAsync()
        {
            _cts.Cancel();
            try { await _loop; await _watch; } catch (Exception) { /* a terminar */ }
            await Consumer.DisposeAsync();
            _cts.Dispose();
        }
    }
}
