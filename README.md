# Atividade 2 da disciplina de Orquestração de Workflows

Atividade 2 realizada por Rafael Santos Souza da disciplina Orquestração de workflows
ministrada pelo prof. Reinaldo Carlos Mendes na PUC MINAS.

A **Calango Investimentos** comprou 70% de um marketplace. O MVP da Atividade 1 rodava com
`LocalExecutor` e dava conta do recado — até a primeira Black Friday, quando o volume foi 8x maior
entre 20h e 23h e as tasks ficaram mais de uma hora na fila. Manter 5 workers ligados o dia todo
resolveria o pico, mas pagaria por máquina ociosa o resto do tempo.

Este projeto reconstrói o pipeline como um **Airflow distribuído com CeleryExecutor** e acrescenta
uma **escala automática** que acompanha a demanda, entre 1 e 5 workers, sem intervenção manual e
sem perder trabalho.

```
                    ┌──────────────────────── NÚCLEO (calango-scheduler) ───────────────────────┐
                    │  api-server (8080)   scheduler   dag-processor   triggerer   flower(5555) │
                    │  postgres (metadados)   redis (fila)   redis-commander (8081)             │
                    │  postgres-dw  ->  Data Warehouse do marketplace (5435)                    │
                    └───────────────┬──────────────────────────────────┬───────────────────────-┘
                                    │ publica as tasks na fila         │ Execution API
                                    v                                  v
                    ┌──────────────────────── WORKERS (calango-workers) ───────────────────────-┐
                    │  airflow-worker x N   (3 fixos  ->  N dinâmicos via --scale)              │
                    └───────────────────────────────┬──────────────────────────────────────────-┘
                                                    ^ cria / remove réplicas
                    ┌───────────────────────────────┴─────────── AUTOSCALER ───────────────────-┐
                    │  mede LLEN default + tasks ativas  ->  clamp(ceil(demanda/2), 1, 5)       │
                    └──────────────────────────────────────────────────────────────────────────-┘
```

## O que o pipeline faz

A DAG `ingestao_marketplace` captura as três informações da
[FakeStore API](https://fakestoreapi.com/docs) — **users**, **products** e **carts** — **em paralelo**,
e grava no Data Warehouse em duas camadas:

| Camada | Conteúdo |
| --- | --- |
| `raw.fakestore_payload` | o payload da API como veio, em JSONB — um lote por execução e entidade |
| `analytics.usuarios` · `produtos` · `carrinhos` · `carrinho_itens` | tabelas normalizadas, com UPSERT idempotente |
| `analytics.execucoes_ingestao` | uma linha por execução, com os workers que participaram |

```
preparar_estrutura
      ├──> extrair_users    ──> carregar_users    ──┐
      ├──> extrair_products ──> carregar_products ──┼──> consolidar_execucao
      └──> extrair_carts    ──> carregar_carts    ──┘
```

As três capturas não dependem umas das outras: o scheduler publica as três na fila ao mesmo tempo
e o Celery as distribui entre os workers disponíveis. Cada captura dorme `segundos_simulados`
(padrão 20s) para simular o processamento do pico.

## Os três projetos Compose

O ponto central da atividade é que **o núcleo e os workers são projetos Compose separados**,
ligados pela rede `calango-scheduler_airflow-net`. É isso que permite destruir, recriar e
redimensionar os workers sem encostar no scheduler.

| Pasta | Projeto | Papel |
| --- | --- | --- |
| `airflow-scheduler/` | `calango-scheduler` | núcleo: bancos, fila, api-server, scheduler, dag-processor, triggerer, Flower |
| `airflow-workers/` | `calango-workers` | os workers. Dois arquivos: `-workers.yaml` (3 fixos) e `-workers-dynamic.yaml` (`--scale`) |
| `airflow-autoscaler/` | `calango-autoscaler` | observa a fila e ajusta a capacidade |

> Os dois composes de worker usam o **mesmo** nome de projeto. Dê `down` em um antes de subir o outro.

---

# Roteiro de execução

Todos os comandos em **bash**, a partir da raiz do repositório, na ordem do enunciado — do começo
ao fim.

A saída de terminal de cada etapa está salva em `evidencias/logs/NN_*.log`, e os prints das
interfaces em `evidencias/prints/`. Nos logs os caminhos dos `docker compose -f` aparecem
absolutos, porque a execução foi feita sem trocar de pasta — os comandos são os mesmos abaixo.

## Etapa 00 — Preparação

Pré-requisitos: **git** e **Docker** com uns 6 GB de memória disponíveis. No Windows, use o Git Bash
ou o WSL — os comandos abaixo são bash.

```bash
docker --version
docker compose version
```

Clone o repositório e entre nele:

```bash
git clone https://github.com/Rafasansouza/atividade2-orquestracao-de-workflows.git
cd atividade2-orquestracao-de-workflows
```

Cada um dos três projetos Compose tem o seu `.env`, que não vai para o repositório. Copie os
exemplos:

```bash
cp airflow-scheduler/.env.example  airflow-scheduler/.env
cp airflow-workers/.env.example    airflow-workers/.env
cp airflow-autoscaler/.env.example airflow-autoscaler/.env
```

Os `.env.example` já vêm com a mesma `FERNET_KEY` e o mesmo `JWT_SECRET` nos três — e precisam
continuar iguais. Com chaves diferentes, o worker não decifra a Connection do DW e toda task falha
com 401 na Execution API.

A partir daqui todos os comandos partem da raiz do repositório.

## Etapa 01 — Subir o núcleo

Os workers **não** sobem aqui: eles vivem em outro projeto Compose. É essa separação que torna a
estrutura distribuída.

```bash
cd airflow-scheduler
docker compose -f docker-compose-scheduler.yaml up -d
```

A primeira subida demora alguns minutos: baixa a imagem do Airflow e roda o `airflow-init`, que
aplica as migrations e cria o usuário admin, o pool `carga_dw` e a Connection `postgres_marketplace`.

Confira que tudo ficou `healthy` e que a DAG carregou sem erro de import:

```bash
docker compose -f docker-compose-scheduler.yaml ps
docker compose -f docker-compose-scheduler.yaml exec -T airflow-scheduler airflow dags list
docker compose -f docker-compose-scheduler.yaml exec -T airflow-scheduler airflow dags list-import-errors
```

| Interface | Endereço | Credencial |
| --- | --- | --- |
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| Flower (workers Celery) | http://localhost:5555 | — |
| Redis Commander (a fila) | http://localhost:8081 | — |
| Data Warehouse | `localhost:5435`, base `marketplace` | `marketplace` / `marketplace` |

As portas publicadas saem do `.env`. Se alguma já estiver em uso na sua máquina, o container
correspondente falha com `port is already allocated` — ajuste `DW_PORT`, `AIRFLOW_PORT`,
`FLOWER_PORT` ou `REDIS_COMMANDER_PORT` em `airflow-scheduler/.env` e suba de novo.

Neste momento o Flower mostra **"No workers are available"**.

## Etapa 02 — Estrutura distribuída com 3 workers fixos

> *"Criar uma estrutura distribuída do Airflow utilizando o CeleryExecutor. A quantidade de Workers
> deve ser fixada em 3 para execução."*

A quantidade está **fixada no arquivo**: o `docker-compose-workers.yaml` declara três serviços com
nome próprio (`airflow-worker-1/2/3`). Para mudar seria preciso editar o YAML.

```bash
cd ../airflow-workers
docker compose -f docker-compose-workers.yaml up -d
docker compose -f docker-compose-workers.yaml ps
```

Confirme que os três se registraram no Celery (é a mesma lista que o Flower mostra):

```bash
docker exec calango-worker-1 \
    celery --app airflow.providers.celery.executors.celery_executor.app inspect ping
```

## Etapa 03 — Executar o pipeline

```bash
docker exec calango-scheduler-svc airflow dags trigger ingestao_marketplace -r manual_01
```

Acompanhe até terminar e veja o estado de cada task:

```bash
docker exec calango-scheduler-svc airflow dags list-runs ingestao_marketplace --limit 3
docker exec calango-scheduler-svc airflow tasks states-for-dag-run ingestao_marketplace manual_01
```

A prova da distribuição está no DW — a coluna `workers` registra em quais workers as capturas
rodaram:

```bash
docker exec calango-dw psql -U marketplace -d marketplace -c \
    "SELECT run_id, qtd_users, qtd_products, qtd_carts, workers
       FROM analytics.execucoes_ingestao ORDER BY concluido_em DESC LIMIT 3;"
```

Na UI, abra o **Graph** da execução: as três capturas aparecem lado a lado, todas verdes.

## Etapa 04 — Interromper e destruir os workers

> *"Interrompa a execução dos containers (workers) e destrua os mesmos."*

`stop` interrompe (o container para, mas continua existindo); `down` destrói.

```bash
docker compose -f docker-compose-workers.yaml stop
docker compose -f docker-compose-workers.yaml ps --all
docker compose -f docker-compose-workers.yaml down
docker compose -f docker-compose-workers.yaml ps --all
```

O núcleo não é tocado — confira que ninguém reiniciou:

```bash
docker compose -f ../airflow-scheduler/docker-compose-scheduler.yaml ps
```

No Flower os workers passam a aparecer como **Offline**, com o histórico preservado.

## Etapa 05 — Estrutura dinâmica, subindo com 5 workers

> *"Modifique a estrutura distribuída do Airflow com o CeleryExecutor para criar a quantidade de
> Workers de forma dinâmica. Levante os serviços, utilizando 5 Workers."*

A mudança de estrutura está no arquivo: em vez de três serviços nomeados, agora existe **um**
serviço `airflow-worker`, sem `container_name` e sem `hostname`. A quantidade vira argumento de
linha de comando.

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=5
docker compose -f docker-compose-workers-dynamic.yaml ps
```

Sem `hostname` fixo, cada réplica se registra como `celery@<id do container>`:

```bash
docker compose -f docker-compose-workers-dynamic.yaml exec -T --index 1 airflow-worker \
    celery --app airflow.providers.celery.executors.celery_executor.app inspect ping
```

## Etapa 06 — Reduzir para 2 sem derrubar os serviços

> *"Sem derrubar os serviços diminua para 2 Workers apenas."*

A chave é o `--no-recreate`: o Compose remove só as réplicas que sobram e não encosta nos containers
que já estão rodando. Anote o `StartedAt` dos serviços do núcleo antes e depois — se o valor não
mudar, nada foi recriado.

```bash
nucleo="calango-apiserver calango-scheduler-svc calango-dag-processor calango-triggerer \
        calango-flower calango-postgres calango-redis calango-dw"

docker inspect --format '{{.Name}} {{.State.StartedAt}}' $nucleo

docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=2
docker compose -f docker-compose-workers-dynamic.yaml ps

docker inspect --format '{{.Name}} {{.State.StartedAt}}' $nucleo
```

## Etapa 07 — Ligar a escala automática

> *"Pesquise e implemente uma abordagem para que a capacidade de processamento acompanhe a demanda
> automaticamente […] no mínimo 1 e no máximo 5 Workers."*

Primeiro deixe a frota no piso, para que o relatório mostre a capacidade **subindo** quando o pico
chegar. O autoscaler precisa de pelo menos um worker no ar: é dele que ele clona as réplicas novas.

```bash
docker compose -f docker-compose-workers-dynamic.yaml up -d --no-recreate --scale airflow-worker=1
```

```bash
cd ../airflow-autoscaler
docker compose -f docker-compose-autoscaler.yaml up -d --build
docker compose -f docker-compose-autoscaler.yaml logs -f autoscaler
```

Com a fila vazia, ele mantém o mínimo de 1 worker. Deixe os logs correndo numa janela e abra outra
para a etapa seguinte.

## Etapa 08 — Simular o pico

> *"Dispare ao menos 5 execuções da DAG ao mesmo tempo, com cada task de captura simulando um tempo
> de processamento (por exemplo, 20 segundos)."*

5 execuções × 3 capturas = 15 tasks de 20s caindo na fila de uma vez, contra uma frota de 1 worker.
Os cinco disparos vão num `docker exec` só, em paralelo dentro do container — chamar o CLI cinco
vezes seguidas custaria ~5s por chamada só de inicialização, e o pico ficaria escalonado:

```bash
docker exec calango-scheduler-svc bash -c '
  for i in 1 2 3 4 5; do
    airflow dags trigger ingestao_marketplace -r pico_$i &
  done
  wait'
```

Numa segunda janela, acompanhe a capacidade acompanhando a demanda:

```bash
while true; do
  workers=$(docker ps -q --filter 'label=com.docker.compose.project=calango-workers' | wc -l)
  fila=$(docker exec calango-redis redis-cli LLEN default)
  echo "$(date +%H:%M:%S)  workers=$workers  fila=$fila"
  sleep 5
done
```

A frota sobe de 1 para 5 em um único ciclo de 10s e volta ao piso cerca de 50 segundos depois que a
última execução termina. Confirme que nada falhou:

```bash
docker exec calango-scheduler-svc airflow dags list-runs ingestao_marketplace --limit 5
docker exec calango-scheduler-svc airflow tasks states-for-dag-run ingestao_marketplace pico_1
```

## Etapa 09 — Conferir os dados no Data Warehouse

```bash
docker exec -i calango-dw psql -U marketplace -d marketplace <<'SQL'
SELECT 'raw.fakestore_payload' AS tabela, count(*) AS linhas FROM raw.fakestore_payload
UNION ALL SELECT 'analytics.usuarios',       count(*) FROM analytics.usuarios
UNION ALL SELECT 'analytics.produtos',       count(*) FROM analytics.produtos
UNION ALL SELECT 'analytics.carrinhos',      count(*) FROM analytics.carrinhos
UNION ALL SELECT 'analytics.carrinho_itens', count(*) FROM analytics.carrinho_itens
ORDER BY 1;
SQL
```

As tabelas `analytics` são idempotentes: por mais que o pipeline rode, ficam com os 10 usuários,
20 produtos e 7 carrinhos que a FakeStore expõe. Já `raw.fakestore_payload` guarda um lote por
execução e por entidade.

Faturamento por categoria, cruzando as vendas com o catálogo:

```bash
docker exec -i calango-dw psql -U marketplace -d marketplace <<'SQL'
SELECT p.categoria,
       sum(i.quantidade)                     AS itens_vendidos,
       round(sum(i.quantidade * p.preco), 2) AS faturamento
FROM analytics.carrinho_itens i
JOIN analytics.produtos p ON p.id = i.produto_id
GROUP BY p.categoria ORDER BY faturamento DESC;
SQL
```

## Encerrar

```bash
cd ..
docker compose -f airflow-autoscaler/docker-compose-autoscaler.yaml down
docker compose -f airflow-workers/docker-compose-workers-dynamic.yaml down
docker compose -f airflow-scheduler/docker-compose-scheduler.yaml down
```

Acrescente `-v` ao último comando para apagar também os volumes (metadados do Airflow e dados do DW).

---

## Escala automática

Resumo — a justificativa completa, com as alternativas consideradas, está em
`airflow-autoscaler/autoscaler.py` e na seção 10 do relatório:

```
fila     = LLEN "default" no Redis          (tasks que nenhum worker pegou)
ativas   = active() + reserved() do Celery  (tasks já em execução ou entregues)
demanda  = fila + ativas
desejado = clamp(ceil(demanda / WORKER_CONCURRENCY), 1, 5)
```

- **Sobe na hora.** Fila cheia é relatório atrasado para a área de crédito.
- **Desce com histerese**: só após 3 leituras seguidas pedindo menos, para não oscilar.
- **Não perde trabalho**: antes de remover um container, manda um `shutdown` do Celery para
  aquele worker (warm shutdown — ele termina o que está rodando e para de pegar tasks novas) e
  espera o container sair. Os workers também sobem com `DUMB_INIT_SETSID=0` e
  `stop_grace_period: 180s`, para que um SIGTERM do Docker tenha o mesmo efeito.

Trilha de decisão em `evidencias/logs/escala_automatica.csv`:

```
horario;fila;ativas;demanda;workers;desejado;acao
2026-12-02 00:00:24;0;0;0;1;1;-                 <- calmaria, no piso
2026-12-02 00:00:45;13;2;15;1;5;subiu 1->5      <- o pico chega: 15 tasks
2026-12-02 00:01:19;5;10;15;5;5;-               <- 5 workers x 2 = 10 em execucao
2026-12-02 00:01:53;0;1;1;5;1;aguardando (1/3)  <- histerese segura a descida
2026-12-02 00:02:48;0;0;0;5;1;desceu 5->1       <- drena e remove 4 workers
2026-12-02 00:03:04;0;0;0;1;1;-                 <- de volta ao piso
```

## Onde está cada requisito

| Requisito do enunciado | Onde |
| --- | --- |
| Captura de Users, Products e Carts | `dags/ingestao_marketplace.py` + `src/calango/api.py` |
| Paralelizar a captura dos 3 dados | as três tasks `extrair_*`, sem dependência entre si |
| Armazenar em banco de dados ("outra estrutura") | serviço `db-marketplace` + `src/calango/warehouse.py` |
| Estrutura distribuída com CeleryExecutor | `airflow-scheduler/` + `airflow-workers/` |
| Workers fixados em 3 | `airflow-workers/docker-compose-workers.yaml` |
| Interromper e destruir os workers | Etapa 04 |
| Quantidade de workers de forma dinâmica | `airflow-workers/docker-compose-workers-dynamic.yaml` |
| Levantar com 5 workers | Etapa 05 |
| Reduzir para 2 sem derrubar os serviços | Etapa 06 (`--no-recreate`) |
| Capacidade acompanhando a demanda (1..5) | `airflow-autoscaler/autoscaler.py` |
| Ajuste sem perda de trabalho | warm shutdown + `DUMB_INIT_SETSID=0` + `stop_grace_period` |
| Simular o pico (5 execuções, 20s por captura) | Etapa 08 |
| TaskFlow API (`@dag` / `@task`) | `dags/ingestao_marketplace.py` |
| Dependências saindo da chamada das funções | `capturar(entidade, lote)` recebe o retorno de `preparar_estrutura()` |
| XComs automáticos via `return`, só dados pequenos | as tasks devolvem resumos; o payload vai direto para `raw` |
| Timezone `America/Sao_Paulo` com pendulum, `start_date`, `catchup=False` | cabeçalho do `@dag` |
| Relatório com evidências | `evidencias/RELATORIO.pdf` |

## Estrutura do repositório

```
atividade2-orquestracao-de-workflows/
├── airflow-scheduler/          # núcleo
│   ├── docker-compose-scheduler.yaml
│   ├── dags/ingestao_marketplace.py
│   └── src/calango/{api,warehouse}.py
├── airflow-workers/            # workers: 3 fixos e dinâmicos
├── airflow-autoscaler/         # escala automática
└── evidencias/
    ├── RELATORIO.pdf           # o relatório da entrega
    ├── logs/                   # saída de terminal de cada etapa
    └── prints/                 # telas do Airflow, do Flower e do Redis Commander
```
