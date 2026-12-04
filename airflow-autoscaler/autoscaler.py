"""Escala automatica dos workers Celery do Airflow.

PROBLEMA
    Na Black Friday o volume foi 8x maior, concentrado entre 20h e 23h. Com
    workers fixos, ou a fila estoura no pico, ou se paga por maquina ociosa o
    resto do dia. A diretoria pediu capacidade que acompanhe a demanda, entre
    1 e 5 workers.

EM QUE INFORMACAO A DECISAO SE BASEIA
    No tamanho do trabalho pendente, medido direto na origem — o broker:

        fila    = LLEN da lista "default" no Redis
                  (tasks que o scheduler ja publicou e NENHUM worker pegou)
        ativas  = soma de active() + reserved() do Celery
                  (tasks em execucao + tasks ja entregues a um worker)
        demanda = fila + ativas

    A capacidade de um worker e a sua concorrencia (WORKER_CONCURRENCY), logo:

        desejado = ceil(demanda / concorrencia), limitado a [MIN, MAX]

    E o mesmo sinal que o KEDA usa no scaler "redis" do Kubernetes. A vantagem
    sobre medir CPU e que a fila cresce no instante em que o trabalho chega,
    antes de qualquer maquina ficar saturada.

QUANDO AUMENTA
    Imediatamente. Fila cheia e dinheiro parado: o atraso para subir um worker
    ja e penalidade suficiente.

QUANDO DIMINUI
    So depois de CICLOS_PARA_REDUZIR leituras seguidas pedindo menos (histerese).
    Sem isso, a capacidade oscilaria a cada vale momentaneo da fila.

COMO NAO PERDER TRABALHO
    Antes de remover um container, o autoscaler manda um "shutdown" do Celery
    para aquele worker especifico. O Celery faz warm shutdown: para de aceitar
    tasks novas e termina as que ja estao rodando. So depois que o container
    sai (ou no maximo apos SEGUNDOS_DRENAGEM) ele e removido.
    Os workers tambem sobem com DUMB_INIT_SETSID=0, para que um SIGTERM vindo
    do Docker tenha o mesmo efeito.

COMO A CAPACIDADE MUDA NA PRATICA
    Criando e removendo replicas do servico "airflow-worker" do projeto
    Compose "calango-workers" — exatamente o que
    "docker compose -f docker-compose-workers-dynamic.yaml up -d --scale
    airflow-worker=N" faz a mao. Cada replica nova e um clone fiel de uma ja
    existente (mesma imagem, env, volumes, rede e rotulos do Compose), com o
    numero de replica incrementado. Por manter os rotulos, o
    "docker compose ... ps" continua enxergando e contando os workers.
"""

from __future__ import annotations

import logging
import math
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import docker
import redis
from celery import Celery

# =============================================================================
# Configuracao (toda via variavel de ambiente — veja docker-compose-autoscaler.yaml)
# =============================================================================
PROJETO = os.getenv("COMPOSE_PROJETO", "calango-workers")
SERVICO = os.getenv("COMPOSE_SERVICO", "airflow-worker")

BROKER_URL = os.getenv("BROKER_URL", "redis://calango-redis:6379/0")
FILA = os.getenv("FILA", "default")

MIN_WORKERS = int(os.getenv("MIN_WORKERS", "1"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "5"))
CONCORRENCIA = int(os.getenv("WORKER_CONCURRENCY", "2"))

INTERVALO = int(os.getenv("INTERVALO_SEGUNDOS", "10"))
CICLOS_PARA_REDUZIR = int(os.getenv("CICLOS_PARA_REDUZIR", "3"))
SEGUNDOS_DRENAGEM = int(os.getenv("SEGUNDOS_DRENAGEM", "180"))

ARQUIVO_CSV = Path(os.getenv("ARQUIVO_CSV", "/evidencias/logs/escala_automatica.csv"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("autoscaler")

docker_client = docker.from_env()
api = docker_client.api
celery_app = Celery(broker=BROKER_URL)
redis_client = redis.Redis.from_url(BROKER_URL)

# Guarda a configuracao do ultimo worker visto. Permite recriar o minimo mesmo
# que, por algum motivo, a frota tenha chegado a zero.
_molde: dict | None = None

_parar = False


# =============================================================================
# Leitura do estado
# =============================================================================
def listar_workers() -> list:
    """Containers do servico airflow-worker, ordenados pelo numero da replica."""
    containers = docker_client.containers.list(
        all=True,
        filters={
            "label": [
                f"com.docker.compose.project={PROJETO}",
                f"com.docker.compose.service={SERVICO}",
            ]
        },
    )
    vivos = [c for c in containers if c.status in ("running", "restarting", "created")]
    return sorted(vivos, key=numero_da_replica)


def numero_da_replica(container) -> int:
    rotulo = container.labels.get("com.docker.compose.container-number", "0")
    try:
        return int(rotulo)
    except ValueError:
        return 0


def medir_demanda() -> tuple[int, int]:
    """Devolve (tasks na fila, tasks ja entregues a algum worker)."""
    try:
        fila = int(redis_client.llen(FILA))
    except redis.RedisError as erro:
        log.warning("Nao consegui ler a fila no Redis: %s", erro)
        fila = 0

    ativas = 0
    try:
        inspetor = celery_app.control.inspect(timeout=3.0)
        for metodo in (inspetor.active, inspetor.reserved):
            resposta = metodo() or {}
            ativas += sum(len(tasks) for tasks in resposta.values())
    except Exception as erro:  # noqa: BLE001 — inspect levanta varios tipos
        log.warning("Nao consegui inspecionar os workers Celery: %s", erro)

    return fila, ativas


def calcular_desejado(demanda: int) -> int:
    bruto = math.ceil(demanda / CONCORRENCIA) if demanda else MIN_WORKERS
    return max(MIN_WORKERS, min(MAX_WORKERS, bruto))


# =============================================================================
# Acao: criar replicas
# =============================================================================
def guardar_molde(container) -> None:
    """Memoriza a configuracao de um worker para poder cloná-lo depois."""
    global _molde
    detalhes = api.inspect_container(container.id)
    config = detalhes["Config"]
    host = detalhes["HostConfig"]
    redes = list(detalhes["NetworkSettings"]["Networks"].keys())

    _molde = {
        "imagem": config["Image"],
        "cmd": config.get("Cmd"),
        "entrypoint": config.get("Entrypoint"),
        "env": config.get("Env") or [],
        "user": config.get("User") or "",
        "workdir": config.get("WorkingDir") or "",
        "healthcheck": config.get("Healthcheck"),
        "stop_signal": config.get("StopSignal"),
        "stop_timeout": config.get("StopTimeout"),
        "labels": dict(config.get("Labels") or {}),
        "binds": host.get("Binds") or [],
        "restart_policy": host.get("RestartPolicy") or {"Name": ""},
        "rede": redes[0] if redes else None,
        # calango-workers-airflow-worker-3 -> calango-workers-airflow-worker
        "prefixo_nome": container.name.rsplit("-", 1)[0],
    }


def criar_worker(numero: int) -> str:
    """Cria e inicia uma replica nova, identica as existentes."""
    if _molde is None:
        raise RuntimeError(
            "Nenhum worker disponivel para servir de molde. Suba pelo menos um com: "
            "docker compose -f docker-compose-workers-dynamic.yaml up -d --scale airflow-worker=1"
        )

    nome = f"{_molde['prefixo_nome']}-{numero}"

    rotulos = dict(_molde["labels"])
    # E este rotulo que o docker compose usa para contar as replicas.
    rotulos["com.docker.compose.container-number"] = str(numero)

    host_config = api.create_host_config(
        binds=_molde["binds"],
        network_mode=_molde["rede"],
        restart_policy=_molde["restart_policy"],
    )
    networking = api.create_networking_config(
        {_molde["rede"]: api.create_endpoint_config(aliases=[SERVICO])}
    )

    # Importante: NAO copiar o Hostname do molde. Sem hostname, o Docker usa o
    # ID do novo container, e o Celery registra o worker como celery@<id>. Se
    # dois workers tivessem o mesmo nome, um sobrescreveria o outro no Flower.
    criado = api.create_container(
        image=_molde["imagem"],
        command=_molde["cmd"],
        entrypoint=_molde["entrypoint"],
        environment=_molde["env"],
        user=_molde["user"],
        working_dir=_molde["workdir"],
        labels=rotulos,
        name=nome,
        healthcheck=_molde["healthcheck"],
        stop_signal=_molde["stop_signal"],
        stop_timeout=_molde["stop_timeout"],
        host_config=host_config,
        networking_config=networking,
        detach=True,
    )
    api.start(criado["Id"])
    return nome


def proximo_numero(workers: list) -> int:
    usados = {numero_da_replica(c) for c in workers}
    numero = 1
    while numero in usados:
        numero += 1
    return numero


# =============================================================================
# Acao: remover replicas (sem perder trabalho)
# =============================================================================
def remover_worker(container) -> str:
    """Drena o worker (warm shutdown) e so entao remove o container."""
    detalhes = api.inspect_container(container.id)
    nome_celery = f"celery@{detalhes['Config']['Hostname']}"

    log.info(
        "  drenando %s (%s): warm shutdown, as tasks em andamento vao terminar",
        container.name, nome_celery,
    )
    try:
        celery_app.control.broadcast("shutdown", destination=[nome_celery])
    except Exception as erro:  # noqa: BLE001
        log.warning("  nao consegui enviar o shutdown para %s: %s", nome_celery, erro)

    limite = time.time() + SEGUNDOS_DRENAGEM
    while time.time() < limite:
        container.reload()
        if container.status in ("exited", "dead"):
            break
        time.sleep(2)
    else:
        log.warning(
            "  %s nao encerrou em %ss; enviando SIGTERM pelo Docker",
            container.name, SEGUNDOS_DRENAGEM,
        )
        container.stop(timeout=SEGUNDOS_DRENAGEM)

    container.remove(force=True)
    return container.name


# =============================================================================
# Evidencia
# =============================================================================
def registrar_csv(linha: dict) -> None:
    try:
        ARQUIVO_CSV.parent.mkdir(parents=True, exist_ok=True)
        novo = not ARQUIVO_CSV.exists()
        with ARQUIVO_CSV.open("a", encoding="utf-8") as arquivo:
            if novo:
                arquivo.write("horario;fila;ativas;demanda;workers;desejado;acao\n")
            arquivo.write(
                "{horario};{fila};{ativas};{demanda};{workers};{desejado};{acao}\n".format(**linha)
            )
    except OSError as erro:
        log.warning("Nao consegui gravar o CSV de evidencia: %s", erro)


# =============================================================================
# Laco principal
# =============================================================================
def encerrar(signum, _frame) -> None:
    global _parar
    log.info("Sinal %s recebido: encerrando o autoscaler (os workers continuam no ar)", signum)
    _parar = True


def main() -> int:
    signal.signal(signal.SIGTERM, encerrar)
    signal.signal(signal.SIGINT, encerrar)

    log.info("=" * 78)
    log.info("Autoscaler de workers Celery — Calango Investimentos")
    log.info("  projeto/servico ...... %s / %s", PROJETO, SERVICO)
    log.info("  limites .............. minimo %s, maximo %s workers", MIN_WORKERS, MAX_WORKERS)
    log.info("  concorrencia ......... %s tasks por worker", CONCORRENCIA)
    log.info("  sinal ................ LLEN %s + active/reserved do Celery", FILA)
    log.info("  intervalo ............ %ss", INTERVALO)
    log.info("  histerese p/ reduzir . %s ciclos seguidos", CICLOS_PARA_REDUZIR)
    log.info("=" * 78)

    ciclos_pedindo_menos = 0

    while not _parar:
        workers = listar_workers()
        if workers:
            guardar_molde(workers[-1])

        fila, ativas = medir_demanda()
        demanda = fila + ativas
        atual = len(workers)
        desejado = calcular_desejado(demanda)
        acao = "-"

        # ---- subir: imediato -------------------------------------------------
        if desejado > atual:
            ciclos_pedindo_menos = 0
            try:
                for _ in range(desejado - atual):
                    numero = proximo_numero(listar_workers())
                    nome = criar_worker(numero)
                    log.info("  + worker %s criado", nome)
                acao = f"subiu {atual}->{desejado}"
            except Exception as erro:  # noqa: BLE001
                log.error("  falha ao criar worker: %s", erro)
                acao = "erro ao subir"

        # ---- descer: so com histerese ---------------------------------------
        elif desejado < atual:
            ciclos_pedindo_menos += 1
            if ciclos_pedindo_menos >= CICLOS_PARA_REDUZIR:
                removidos = []
                for container in sorted(workers, key=numero_da_replica, reverse=True)[
                    : atual - desejado
                ]:
                    removidos.append(remover_worker(container))
                log.info("  - workers removidos: %s", ", ".join(removidos))
                acao = f"desceu {atual}->{desejado}"
                ciclos_pedindo_menos = 0
            else:
                acao = f"aguardando ({ciclos_pedindo_menos}/{CICLOS_PARA_REDUZIR})"
        else:
            ciclos_pedindo_menos = 0

        agora = datetime.now(timezone.utc).astimezone()
        log.info(
            "fila=%-3s ativas=%-3s demanda=%-3s | workers=%s desejado=%s | %s",
            fila, ativas, demanda, atual, desejado, acao,
        )
        registrar_csv(
            {
                "horario": agora.strftime("%Y-%m-%d %H:%M:%S"),
                "fila": fila,
                "ativas": ativas,
                "demanda": demanda,
                "workers": atual,
                "desejado": desejado,
                "acao": acao,
            }
        )

        for _ in range(INTERVALO):
            if _parar:
                break
            time.sleep(1)

    return 0


if __name__ == "__main__":
    sys.exit(main())
