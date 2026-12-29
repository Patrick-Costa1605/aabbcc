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

Cada uma tem duas páginas:

- **Laboratório** (`/`): publicação e pedido-resposta lado a lado, tudo manual: juntar instâncias, escolher o modo de
  leitura, publicar, enviar com erro, e fazer sair, desligar de repente ou bloquear cada instância. A frase no topo de cada
  painel explica o que está a acontecer. Cada instância é um processo à parte, que é mesmo morto ou congelado.
- **Comparação** (`/comparacao.html`): cinco blocos para apresentar (distribuição, falhas, operação, C#/.NET e
  adequação) e os resultados medidos. As setas do teclado passam de bloco. O botão **Medir** corre o mesmo teste nas
  duas plataformas (as duas aplicações abertas, cerca de 3 minutos) e guarda em `%LOCALAPPDATA%\LabMensagens`.

O código de cada plataforma está em `KafkaPlatform.cs` e `PulsarPlatform.cs` (publicação) e em
`src/Lab.Messaging.Kafka` e `src/Lab.Messaging.Pulsar` (pedido-resposta). Os topics são criados automaticamente.

Teste de carga na consola:

```
dotnet run --project samples/Lab.Messaging.Cli -- bench --broker Kafka --count 10000 --commit auto
```

## Comportamento

- Erro a processar: 3 tentativas, depois a mensagem vai para o topic `<assunto>.dlq`. O Kafka repete no próprio
  consumidor (as seguintes da partição esperam); o Pulsar pede a reentrega ao broker (as seguintes avançam).
- Aplicação nova: só recebe o que for publicado a partir do momento em que se junta a primeira instância.
- Depois de Recomeçar ou de mudar de modo, os grupos começam sem nada por ler (Kafka: nome novo; Pulsar: apaga a subscrição).
- Serviço de pedidos novo: lê os pedidos anteriores ainda dentro do prazo (no Pulsar, há retenção de 60 min / 100 MB).

## Ler a comparação com cuidado

| Tema | Kafka | Pulsar |
|---|---|---|
| Repartição no grupo | 3 partições; instâncias a mais ficam paradas | `Key_Shared`: reparte por chave, sem partições |
| Processo morto | Detetado ao fim do `session.timeout.ms` (10 s aqui; 45 s por omissão) | A ligação fecha e o broker sabe logo |
| Processo bloqueado | Igual ao anterior (se o processo parar por inteiro) | Só pelo keep-alive do broker: muito mais lento |
| Confirmação na comparação | Em lote a cada 5 s | Mensagem a mensagem, sem esperar |
| Respostas | Um topic comum, lido por todas as instâncias | Um topic não persistente por instância |

- Não se testa: falha do broker, replicação, corte de rede, máquina desligada da corrente.
- "Produção" não é um ambiente real: um broker sem replicação; no Pulsar, é outro namespace do mesmo broker.
- Sem TLS nem autenticação.
- A DotPulsar 6.0.1 não liga `TCP_NODELAY`: mensagens pequenas seguidas podem esperar cerca de 40 ms (medido em Linux).
- Os parâmetros por omissão podem ser afinados nos dois lados; os tempos medidos refletem os desta demo.
