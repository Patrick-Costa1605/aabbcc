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

Cada uma tem o seu `appsettings.json`. `samples/Lab.Web.Common` tem os cenários e as páginas iguais nas duas.

Na primeira vez, em cada ambiente e plataforma, carregue em **Preparar topics** (ou corra o `setup` abaixo).

```
dotnet run --project samples/Lab.Messaging.Cli -- setup --broker Pulsar --env Teste
dotnet run --project samples/Lab.Messaging.Cli -- bench --broker Kafka --count 10000 --commit auto
```

O ambiente de um `bench` escolhe-se com `--env`. Os topics `lab.bench` ficam criados no broker.

## Comportamento

- Processamento com erro: 3 tentativas, depois a mensagem vai para o topic `<assunto>.dlq`. Só então é confirmada.
- Grupo de subscritores novo: só recebe o que for publicado depois de estar ligado.
- Serviço de pedidos novo: lê os pedidos anteriores ainda dentro do prazo (no Pulsar, há retenção de 60 min / 100 MB).

## Página "Modos de leitura"

Usa o cliente de cada plataforma diretamente, para mostrar o que as distingue.

| | Kafka | Pulsar |
|---|---|---|
| Modos | Grupo com rebalance total (Range) ou incremental (CooperativeSticky) | Exclusive, Failover, Shared, Key_Shared |
| Rejeitar uma mensagem | A partição volta atrás e espera: mantém a ordem | Só essa é reentregue; em Shared há ordem a perder |
| Voltar atrás | Cada consumidor muda de posição nas partições | `seek` na subscrição |
| Entrega adiada | Não existe | Só em Shared |

Share groups do Kafka: a `Confluent.Kafka` 2.16.0 não tem consumidor para eles, por isso não estão demonstrados.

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
