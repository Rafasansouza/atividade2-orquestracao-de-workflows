"""Ingestao diaria do marketplace da Calango Investimentos.

Captura users, products e carts da FakeStore API e grava no Data Warehouse
(PostgreSQL), em duas camadas: raw (JSONB cru) e analytics (normalizada).

Topologia (linear -> fan-out -> fan-in):

    preparar_estrutura
          |
          +--> extrair_users    --> carregar_users    --+
          +--> extrair_products --> carregar_products --+--> consolidar_execucao
          +--> extrair_carts    --> carregar_carts    --+

As tres capturas sao independentes entre si: o scheduler publica as tres na
fila do Redis ao mesmo tempo e o Celery as distribui entre os workers
disponiveis. E dai que vem o paralelismo pedido na atividade — nada neste
arquivo fala de Celery, Redis ou workers; quem distribui e o EXECUTOR,
configurado no docker-compose.

Cada captura dorme `segundos_simulados` (padrao 20s) para simular o tempo de
processamento do pico de Black Friday. E esse tempo que mantem a fila cheia
e da ao autoscaler o sinal para aumentar a capacidade.

Os XComs sao automaticos (via `return`) e carregam apenas resumos de poucos
bytes; o payload da API nunca passa por eles — vai direto para a camada raw.
"""

from __future__ import annotations

import logging
import socket
import time
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from calango import api, warehouse

logger = logging.getLogger(__name__)

# As tres informacoes disponiveis na API, conforme o enunciado.
ENTIDADES = ("users", "products", "carts")

FUSO = "America/Sao_Paulo"


@dag(
    dag_id="ingestao_marketplace",
    description="Captura users, products e carts da FakeStore e grava no DW (CeleryExecutor)",
    # Relatorio diario para a area de credito, as 07:00 de Sao Paulo.
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz=FUSO),
    catchup=False,
    # Precisa comportar as 5 execucoes simultaneas da simulacao de pico.
    max_active_runs=10,
    tags=["calango", "marketplace", "celery", "distribuido"],
    params={
        # Tempo de processamento simulado em cada task de captura.
        # Na simulacao do pico:  airflow dags trigger -c '{"segundos_simulados": 20}'
        "segundos_simulados": 20,
    },
    default_args={
        "owner": "engenharia-de-dados",
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
    },
)
def ingestao_marketplace():
    # -------------------------------------------------------------------------
    # preparar_estrutura: cria schemas e tabelas do DW e devolve o lote_id.
    # -------------------------------------------------------------------------
    # O retorno (o run_id da execucao) e o que amarra as tasks seguintes: cada
    # captura recebe esse valor como argumento, e e dai que sai a dependencia,
    # sem precisar de ">>".
    #
    # Com varias execucoes simultaneas o CREATE ... IF NOT EXISTS pode esbarrar
    # em outra transacao criando a mesma tabela; por isso os retries curtos.
    @task(retries=4, retry_delay=timedelta(seconds=5))
    def preparar_estrutura() -> str:
        warehouse.criar_estrutura()
        lote_id = get_current_context()["dag_run"].run_id
        logger.info("Lote desta execucao: %s", lote_id)
        return lote_id

    # -------------------------------------------------------------------------
    # capturar: uma chamada a API + gravacao na camada raw.
    # -------------------------------------------------------------------------
    # Vira tres tasks independentes (extrair_users, extrair_products,
    # extrair_carts) via .override(task_id=...). Como nenhuma depende da outra,
    # as tres vao para a fila ao mesmo tempo.
    @task(
        # A FakeStore oscila quando as 5 execucoes batem juntas, entao aqui a
        # espera entre as tentativas dobra a cada falha.
        retries=3,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=2),
    )
    def capturar(entidade: str, lote_id: str) -> dict:
        contexto = get_current_context()
        segundos = int(contexto["params"]["segundos_simulados"])
        worker = socket.gethostname()
        inicio = time.monotonic()

        logger.info("[%s] Capturando no worker %s", entidade, worker)
        payload = api.buscar(entidade)
        registros = warehouse.gravar_raw(entidade, lote_id, worker, payload)

        # Simula o processamento pesado do pico de vendas.
        logger.info("[%s] Simulando %ss de processamento", entidade, segundos)
        time.sleep(segundos)

        # XCom pequeno: so o resumo, nunca o payload.
        return {
            "entidade": entidade,
            "lote_id": lote_id,
            "registros": registros,
            "worker": worker,
            "duracao_s": round(time.monotonic() - inicio, 1),
        }

    # -------------------------------------------------------------------------
    # carregar: promove o lote de raw para analytics, em SQL.
    # -------------------------------------------------------------------------
    # O pool carga_dw (6 slots, criado pelo airflow-init) limita quantas cargas
    # escrevem no DW ao mesmo tempo, mesmo com muitos workers ligados.
    @task(pool="carga_dw")
    def carregar(captura: dict) -> dict:
        linhas = warehouse.carregar(captura["entidade"], captura["lote_id"])
        return {
            "entidade": captura["entidade"],
            "linhas": linhas,
            "worker": socket.gethostname(),
        }

    # -------------------------------------------------------------------------
    # consolidar_execucao: fan-in. Recebe os 6 resumos e fecha a execucao.
    # -------------------------------------------------------------------------
    # Tambem roda em um worker qualquer: os dados chegam pelos XComs, nao pela
    # memoria, por isso funciona mesmo com os workers em maquinas diferentes.
    @task
    def consolidar_execucao(capturas: list[dict], cargas: list[dict]) -> dict:
        run_id = get_current_context()["dag_run"].run_id
        resumo = warehouse.registrar_execucao(run_id, capturas, cargas)

        logger.info("[RESUMO] Execucao %s concluida", run_id)
        for captura in capturas:
            logger.info(
                "  %-9s -> %3s registros | worker %s | %ss",
                captura["entidade"], captura["registros"],
                captura["worker"], captura["duracao_s"],
            )

        workers = resumo["workers"]
        if len(workers) > 1:
            logger.info(
                "[RESUMO] Distribuicao confirmada: %s workers distintos (%s)",
                len(workers), ", ".join(workers),
            )
        else:
            logger.info(
                "[RESUMO] As 3 capturas rodaram no mesmo worker (%s). Cada worker "
                "aceita varias tasks ao mesmo tempo, entao isso e normal quando a "
                "capacidade esta folgada — confira o Flower.",
                workers[0],
            )
        return resumo

    # -------------------------------------------------------------------------
    # Grafo de dependencias
    # -------------------------------------------------------------------------
    # Chamar uma funcao @task nao executa nada agora: so registra a task na DAG.
    lote = preparar_estrutura()

    # Uma task de captura por entidade. O grafo fica deliberadamente plano
    # (sem TaskGroup) para que o Graph da UI mostre as tres capturas lado a
    # lado — e exatamente essa a evidencia de paralelismo pedida na atividade.
    capturas = [
        capturar.override(task_id=f"extrair_{entidade}")(entidade, lote)
        for entidade in ENTIDADES
    ]

    cargas = [
        carregar.override(task_id=f"carregar_{entidade}")(captura)
        for entidade, captura in zip(ENTIDADES, capturas)
    ]

    # Passar as listas como argumento ja cria a dependencia: consolidar so roda
    # depois que as seis tasks terminarem.
    consolidar_execucao(capturas, cargas)


ingestao_marketplace()
