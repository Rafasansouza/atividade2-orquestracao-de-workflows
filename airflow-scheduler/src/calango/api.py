"""Cliente da API do marketplace (FakeStore).

Sao tres recursos independentes — users, products e carts — e e justamente
por serem independentes que as tres capturas podem rodar em paralelo, cada
uma em um worker Celery diferente.
"""

from __future__ import annotations

import logging

import requests

logger = logging.getLogger(__name__)

BASE_URL = "https://fakestoreapi.com"
TIMEOUT_SEGUNDOS = 20

# Nome da entidade -> caminho no Swagger (https://fakestoreapi.com/docs).
ENDPOINTS = {
    "users": "/users",
    "products": "/products",
    "carts": "/carts",
}


class FalhaNaAPI(Exception):
    """Erro ao conversar com a API do marketplace."""


def buscar(entidade: str) -> list[dict]:
    """Busca uma entidade na FakeStore e devolve o payload cru.

    O payload NAO vira XCom: quem chama grava direto na camada raw do Data
    Warehouse e devolve so um resumo. Qualquer problema de rede, status HTTP
    ou JSON invalido vira FalhaNaAPI, que marca a task como falha e deixa o
    Airflow acionar o retry.
    """
    if entidade not in ENDPOINTS:
        raise FalhaNaAPI(f"Entidade desconhecida: {entidade}")

    url = f"{BASE_URL}{ENDPOINTS[entidade]}"

    try:
        resposta = requests.get(url, timeout=TIMEOUT_SEGUNDOS)
        resposta.raise_for_status()
        payload = resposta.json()
    except (requests.RequestException, ValueError) as erro:
        raise FalhaNaAPI(f"Nao foi possivel buscar {entidade} em {url}: {erro}") from erro

    if not isinstance(payload, list) or not payload:
        raise FalhaNaAPI(f"A API respondeu com uma lista vazia para {entidade}")

    logger.info("Recebidos %s registros de %s", len(payload), entidade)
    return payload
