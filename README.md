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

Cada uma tem uma página com seis cenários (mais dois extra): carregar em **Executar** e esperar pelo resultado.
Os topics são criados automaticamente. `/dashboard.html`, em qualquer das duas, compara os últimos resultados
(guardados em `%LOCALAPPDATA%\LabMensagens`). `samples/Lab.Web.Common` tem o código e as páginas comuns.

No cenário 5 as máquinas foram escolhidas para ficarem equilibradas nas 3 partições do Kafka.

Teste de carga na consola:

```
dotnet run --project samples/Lab.Messaging.Cli -- bench --broker Kafka --count 10000 --commit auto
```

## Comportamento

- Processamento com erro: 3 tentativas, depois a mensagem vai para o topic `<assunto>.dlq`. Só então é confirmada.
- Grupo de subscritores novo: só recebe o que for publicado depois de estar ligado.
- Serviço de pedidos novo: lê os pedidos anteriores ainda dentro do prazo (no Pulsar, há retenção de 60 min / 100 MB).

## Ler a comparação com cuidado

| Tema | Kafka | Pulsar |
|---|---|---|
| Repartição no grupo | 3 partições; instâncias a mais ficam paradas | `Key_Shared`: reparte por chave, sem partições |
| Falha de um processo | Detetada ao fim do `session.timeout.ms` (10 s) | Detetada quando a ligação cai. Uma máquina desligada da corrente demora mais (não testado) |
| Confirmação a cada 5 s | Funcionalidade do Kafka | Emulada por este código |
| Respostas | Um topic comum, lido por todas as instâncias | Um topic não persistente por instância |

- "Produção" não é um ambiente real: um broker sem replicação; no Pulsar, é outro namespace do mesmo broker.
- Sem TLS nem autenticação.
- A deteção de repetidas da interface usa memória partilhada entre instâncias; aplicações reais precisam de guardar os identificadores.
- Para comparar débito e latência, usar a mesma máquina, os mesmos limites de memória e o mesmo modo de confirmação.
