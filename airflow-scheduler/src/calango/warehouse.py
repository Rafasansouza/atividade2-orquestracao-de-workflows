"""Gravacao no Data Warehouse do marketplace, via PostgresHook e Connection.

O MVP da Atividade 01 guardava os dados em uma esteira medalhao de arquivos.
Aqui eles passam a viver em "outra estrutura": um PostgreSQL proprio
(container calango-dw), separado do banco de metadados do Airflow, com duas
camadas dentro do mesmo banco:

    raw        -> o payload da API como veio, em JSONB (uma linha por captura)
    analytics  -> tabelas normalizadas e idempotentes, prontas para consulta

A carga de raw -> analytics e feita em SQL puro, lendo o JSONB. Assim o dado
nao precisa trafegar por XCom nem pela memoria do worker: entre as tasks
circula apenas um resumo de poucos bytes.
"""

from __future__ import annotations

import json
import logging

from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

CONN_ID = "postgres_marketplace"


# =============================================================================
# DDL
# =============================================================================
DDL = """
-- Trava consultiva de transacao: serializa a criacao da estrutura entre
-- execucoes simultaneas da DAG. O IF NOT EXISTS NAO protege dessa corrida —
-- duas transacoes criando o mesmo schema ao mesmo tempo quebram com
-- "duplicate key value violates unique constraint pg_namespace_nspname_index".
-- A trava e liberada sozinha no fim da transacao.
SELECT pg_advisory_xact_lock(815243);

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Camada raw: o payload da FakeStore exatamente como chegou.
CREATE TABLE IF NOT EXISTS raw.fakestore_payload (
    entidade      TEXT        NOT NULL,
    lote_id       TEXT        NOT NULL,
    capturado_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    worker        TEXT        NOT NULL,
    registros     INTEGER     NOT NULL,
    payload       JSONB       NOT NULL,
    PRIMARY KEY (entidade, lote_id)
);

CREATE TABLE IF NOT EXISTS analytics.usuarios (
    id             INTEGER     PRIMARY KEY,
    username       TEXT        NOT NULL,
    nome           TEXT,
    email          TEXT,
    telefone       TEXT,
    cidade         TEXT,
    rua            TEXT,
    numero         INTEGER,
    cep            TEXT,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS analytics.produtos (
    id              INTEGER        PRIMARY KEY,
    titulo          TEXT           NOT NULL,
    categoria       TEXT           NOT NULL,
    preco           NUMERIC(10, 2) NOT NULL,
    avaliacao       NUMERIC(3, 2),
    qtd_avaliacoes  INTEGER,
    atualizado_em   TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS analytics.carrinhos (
    id             INTEGER     PRIMARY KEY,
    usuario_id     INTEGER     NOT NULL,
    data_venda     DATE        NOT NULL,
    qtd_itens      INTEGER     NOT NULL,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS analytics.carrinho_itens (
    carrinho_id  INTEGER NOT NULL,
    produto_id   INTEGER NOT NULL,
    quantidade   INTEGER NOT NULL,
    PRIMARY KEY (carrinho_id, produto_id)
);

-- Uma linha por execucao da DAG: serve de prova de que os 5 runs do pico
-- terminaram e mostra em quais workers cada captura rodou.
CREATE TABLE IF NOT EXISTS analytics.execucoes_ingestao (
    run_id         TEXT        PRIMARY KEY,
    concluido_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    qtd_users      INTEGER     NOT NULL,
    qtd_products   INTEGER     NOT NULL,
    qtd_carts      INTEGER     NOT NULL,
    workers        TEXT        NOT NULL,
    detalhe        JSONB       NOT NULL
);
"""


# =============================================================================
# raw
# =============================================================================
INSERT_RAW = """
INSERT INTO raw.fakestore_payload (entidade, lote_id, worker, registros, payload)
VALUES (%s, %s, %s, %s, %s::jsonb)
ON CONFLICT (entidade, lote_id) DO UPDATE SET
    capturado_em = now(),
    worker       = EXCLUDED.worker,
    registros    = EXCLUDED.registros,
    payload      = EXCLUDED.payload;
"""


# =============================================================================
# raw -> analytics
# =============================================================================
# Em todas as cargas abaixo:
#   - DISTINCT ON / GROUP BY evitam "ON CONFLICT cannot affect row a second
#     time" caso a API devolva o mesmo id duas vezes;
#   - ORDER BY pela chave primaria deixa a ordem de bloqueio igual em todas as
#     transacoes, o que evita deadlock quando varios runs gravam ao mesmo tempo
#     (no pico sao 5 execucoes simultaneas escrevendo as mesmas linhas);
#   - ON CONFLICT DO UPDATE garante idempotencia: rodar de novo atualiza, nao
#     duplica.

CARGA_USUARIOS = """
INSERT INTO analytics.usuarios
    (id, username, nome, email, telefone, cidade, rua, numero, cep, atualizado_em)
SELECT DISTINCT ON (id) *
FROM (
    SELECT (item->>'id')::INTEGER                                      AS id,
           item->>'username'                                           AS username,
           initcap(concat_ws(' ', item->'name'->>'firstname',
                                  item->'name'->>'lastname'))          AS nome,
           item->>'email'                                              AS email,
           item->>'phone'                                              AS telefone,
           item->'address'->>'city'                                    AS cidade,
           item->'address'->>'street'                                  AS rua,
           NULLIF(item->'address'->>'number', '')::INTEGER             AS numero,
           item->'address'->>'zipcode'                                 AS cep,
           now()                                                       AS atualizado_em
    FROM raw.fakestore_payload p,
         LATERAL jsonb_array_elements(p.payload) AS item
    WHERE p.entidade = 'users' AND p.lote_id = %s
) AS origem
ORDER BY id
ON CONFLICT (id) DO UPDATE SET
    username      = EXCLUDED.username,
    nome          = EXCLUDED.nome,
    email         = EXCLUDED.email,
    telefone      = EXCLUDED.telefone,
    cidade        = EXCLUDED.cidade,
    rua           = EXCLUDED.rua,
    numero        = EXCLUDED.numero,
    cep           = EXCLUDED.cep,
    atualizado_em = now();
"""

CARGA_PRODUTOS = """
INSERT INTO analytics.produtos
    (id, titulo, categoria, preco, avaliacao, qtd_avaliacoes, atualizado_em)
SELECT DISTINCT ON (id) *
FROM (
    SELECT (item->>'id')::INTEGER                           AS id,
           item->>'title'                                   AS titulo,
           item->>'category'                                AS categoria,
           (item->>'price')::NUMERIC(10, 2)                 AS preco,
           (item->'rating'->>'rate')::NUMERIC(3, 2)         AS avaliacao,
           (item->'rating'->>'count')::INTEGER              AS qtd_avaliacoes,
           now()                                            AS atualizado_em
    FROM raw.fakestore_payload p,
         LATERAL jsonb_array_elements(p.payload) AS item
    WHERE p.entidade = 'products' AND p.lote_id = %s
) AS origem
ORDER BY id
ON CONFLICT (id) DO UPDATE SET
    titulo         = EXCLUDED.titulo,
    categoria      = EXCLUDED.categoria,
    preco          = EXCLUDED.preco,
    avaliacao      = EXCLUDED.avaliacao,
    qtd_avaliacoes = EXCLUDED.qtd_avaliacoes,
    atualizado_em  = now();
"""

CARGA_CARRINHOS = """
INSERT INTO analytics.carrinhos
    (id, usuario_id, data_venda, qtd_itens, atualizado_em)
SELECT DISTINCT ON (id) *
FROM (
    SELECT (item->>'id')::INTEGER                           AS id,
           (item->>'userId')::INTEGER                       AS usuario_id,
           (item->>'date')::TIMESTAMPTZ::DATE               AS data_venda,
           COALESCE((
               SELECT SUM((prod->>'quantity')::INTEGER)
               FROM jsonb_array_elements(item->'products') AS prod
           ), 0)::INTEGER                                   AS qtd_itens,
           now()                                            AS atualizado_em
    FROM raw.fakestore_payload p,
         LATERAL jsonb_array_elements(p.payload) AS item
    WHERE p.entidade = 'carts' AND p.lote_id = %s
) AS origem
ORDER BY id
ON CONFLICT (id) DO UPDATE SET
    usuario_id    = EXCLUDED.usuario_id,
    data_venda    = EXCLUDED.data_venda,
    qtd_itens     = EXCLUDED.qtd_itens,
    atualizado_em = now();
"""

CARGA_CARRINHO_ITENS = """
INSERT INTO analytics.carrinho_itens (carrinho_id, produto_id, quantidade)
SELECT (item->>'id')::INTEGER                     AS carrinho_id,
       (prod->>'productId')::INTEGER              AS produto_id,
       SUM((prod->>'quantity')::INTEGER)::INTEGER AS quantidade
FROM raw.fakestore_payload p,
     LATERAL jsonb_array_elements(p.payload) AS item,
     LATERAL jsonb_array_elements(item->'products') AS prod
WHERE p.entidade = 'carts' AND p.lote_id = %s
GROUP BY 1, 2
ORDER BY 1, 2
ON CONFLICT (carrinho_id, produto_id) DO UPDATE SET
    quantidade = EXCLUDED.quantidade;
"""

REGISTRAR_EXECUCAO = """
INSERT INTO analytics.execucoes_ingestao
    (run_id, qtd_users, qtd_products, qtd_carts, workers, detalhe)
VALUES (%s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (run_id) DO UPDATE SET
    concluido_em = now(),
    qtd_users    = EXCLUDED.qtd_users,
    qtd_products = EXCLUDED.qtd_products,
    qtd_carts    = EXCLUDED.qtd_carts,
    workers      = EXCLUDED.workers,
    detalhe      = EXCLUDED.detalhe;
"""

# Qual SQL carrega cada entidade. Carrinhos precisam de dois comandos
# (o cabecalho da venda e os itens).
CARGAS: dict[str, tuple[str, ...]] = {
    "users": (CARGA_USUARIOS,),
    "products": (CARGA_PRODUTOS,),
    "carts": (CARGA_CARRINHOS, CARGA_CARRINHO_ITENS),
}

TABELAS_DESTINO = {
    "users": "analytics.usuarios",
    "products": "analytics.produtos",
    "carts": "analytics.carrinhos + analytics.carrinho_itens",
}


# =============================================================================
# Funcoes usadas pela DAG
# =============================================================================
def criar_estrutura() -> None:
    """Cria schemas e tabelas do DW. Idempotente: pode rodar em toda execucao."""
    _hook().run(DDL)
    logger.info("Estrutura do Data Warehouse conferida/criada")


def gravar_raw(entidade: str, lote_id: str, worker: str, payload: list[dict]) -> int:
    """Grava o payload cru na camada raw e devolve quantos registros vieram."""
    registros = len(payload)
    _executar(
        INSERT_RAW,
        (entidade, lote_id, worker, registros, json.dumps(payload)),
    )
    logger.info(
        "raw.fakestore_payload: %s registros de %s gravados no lote %s (worker %s)",
        registros, entidade, lote_id, worker,
    )
    return registros


def carregar(entidade: str, lote_id: str) -> int:
    """Promove o lote de raw para analytics e devolve o total de linhas afetadas."""
    total = 0
    conexao = _hook().get_conn()
    try:
        with conexao.cursor() as cursor:
            for sql in CARGAS[entidade]:
                cursor.execute(sql, (lote_id,))
                total += max(cursor.rowcount, 0)
        conexao.commit()
    finally:
        conexao.close()

    logger.info(
        "%s: %s linhas gravadas a partir do lote %s",
        TABELAS_DESTINO[entidade], total, lote_id,
    )
    return total


def registrar_execucao(run_id: str, capturas: list[dict], cargas: list[dict]) -> dict:
    """Registra o resumo da execucao e devolve o mesmo resumo (vira XCom)."""
    por_entidade = {c["entidade"]: c for c in capturas}
    workers = sorted({c["worker"] for c in capturas})

    resumo = {
        "run_id": run_id,
        "registros": {e: c["registros"] for e, c in por_entidade.items()},
        "linhas_carregadas": {c["entidade"]: c["linhas"] for c in cargas},
        "workers": workers,
    }

    _executar(
        REGISTRAR_EXECUCAO,
        (
            run_id,
            por_entidade["users"]["registros"],
            por_entidade["products"]["registros"],
            por_entidade["carts"]["registros"],
            ", ".join(workers),
            json.dumps(resumo, ensure_ascii=False),
        ),
    )
    logger.info("analytics.execucoes_ingestao: run %s registrada", run_id)
    return resumo


# =============================================================================
# Apoio
# =============================================================================
def _hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=CONN_ID)


def _executar(sql: str, parametros: tuple) -> None:
    """Roda um comando em uma unica transacao e fecha a conexao."""
    conexao = _hook().get_conn()
    try:
        with conexao.cursor() as cursor:
            cursor.execute(sql, parametros)
        conexao.commit()
    finally:
        conexao.close()
