# Laboratório de mensagens: Kafka e Pulsar

Demonstração de publish/subscribe e pedido-resposta, com ambientes de Teste e Produção, sobre Kafka ou Pulsar.
É um laboratório, não é código de produção.

## Correr

Os brokers têm de estar acessíveis nos endereços de `appsettings.json` (por omissão `localhost`; para um servidor
remoto, por exemplo: `ssh -N -L 9092:localhost:9092 -L 9094:localhost:9094 -L 6650:localhost:6650 -L 8080:localhost:8080 utilizador@servidor`).

Duas aplicações separadas:

```
dotnet run --project samples/Lab.Kafka.Web    # http://localhost:5090
dotnet run --project samples/Lab.Pulsar.Web   # http://localhost:5091
```

Cada uma tem três páginas:

- **Laboratório** (`/`): lições passo a passo e controlos à mão (modo de leitura, ligar, enviar, matar, bloquear),
  com o código C# que está a correr. Esse código é o dos ficheiros `KafkaPlatform.cs` / `PulsarPlatform.cs`.
- **Medições** (`/medicoes.html`): seis medições automáticas.
- **Comparação**: `/dashboard.html`, em qualquer das duas, compara os últimos resultados
(guardados em `%LOCALAPPDATA%\LabMensagens`). Os topics são criados automaticamente.

No laboratório e nas medições 1 a 4 cada consumidor é um processo à parte, que é mesmo morto ou congelado.
A medição 5 e os extras correm dentro da própria aplicação.

Teste de carga na consola:

```
dotnet run --project samples/Lab.Messaging.Cli -- bench --broker Kafka --count 10000 --commit auto
```

## Comportamento

- Erro a processar: 3 tentativas, depois a mensagem vai para o topic `<assunto>.dlq`. O Kafka repete no próprio
  consumidor (as seguintes da partição esperam); o Pulsar pede a reentrega ao broker (as seguintes avançam).
- Grupo de subscritores novo: só recebe o que for publicado depois de estar ligado.
- Cada cenário usa um grupo sem nada por ler (Kafka: nome novo; Pulsar: apaga a subscrição).
- Serviço de pedidos novo: lê os pedidos anteriores ainda dentro do prazo (no Pulsar, há retenção de 60 min / 100 MB).

## Ler a comparação com cuidado

| Tema | Kafka | Pulsar |
|---|---|---|
| Repartição no grupo | 3 partições; instâncias a mais ficam paradas | `Key_Shared`: reparte por chave, sem partições |
| Processo morto | Detetado ao fim do `session.timeout.ms` (10 s aqui; 45 s por omissão) | A ligação fecha e o broker sabe logo |
| Processo bloqueado | Igual ao anterior (se o processo parar por inteiro) | Só pelo keep-alive do broker: muito mais lento |
| Confirmação (cenários 3 e 6) | Em lote a cada 5 s | Mensagem a mensagem, sem esperar |
| Respostas | Um topic comum, lido por todas as instâncias | Um topic não persistente por instância |

- Não se testa: falha do broker, replicação, corte de rede, máquina desligada da corrente.
- "Produção" não é um ambiente real: um broker sem replicação; no Pulsar, é outro namespace do mesmo broker.
- Sem TLS nem autenticação.
- Os parâmetros por omissão podem ser afinados nos dois lados; os tempos medidos refletem os desta demo.
