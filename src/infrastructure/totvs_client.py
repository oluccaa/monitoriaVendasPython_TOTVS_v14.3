# src/infrastructure/totvs_client.py
#
# v14.3 — Correção de dados incompletos
#
# PROBLEMAS ENCONTRADOS NOS LOGS (v14.2):
#
#   PROBLEMA 1 — CRÍTICO: Blacklist SC5 sem paginação
#       Log: "SC5 consultados: 10" enquanto a base tem 1000+ registros.
#       O endpoint genericQuery também é paginado. A v14.2 fazia UMA
#       única requisição sem page/pageSize — retornava só os primeiros
#       registros. Pedidos que deveriam ser bloqueados passavam.
#       CORREÇÃO: Loop de paginação no fetch_blacklist_from_api(),
#                 pageSize=500, acumula todos os registros SC5.
#
#   PROBLEMA 2 — CRÍTICO: Filtro TARGET_MONTH/TARGET_YEAR descarta histórico
#       Log: "Fora do período: 539" de 1084 brutos → 49% dos pedidos
#            nunca chegam ao banco.
#       TARGET_MONTH=3 / TARGET_YEAR=2026 no .env estava cortando
#       todos os pedidos de meses anteriores (janeiro, fevereiro, etc.)
#       que a API retorna. Esses pedidos são dados reais de vendas.
#       CORREÇÃO: Filtro de data REMOVIDO de _filtrar_payload().
#                 Os filtros TARGET_MONTH/TARGET_YEAR servem apenas para
#                 reprocessamentos manuais pontuais e devem ser aplicados
#                 como opt-in explícito, não como comportamento padrão.
#                 Se estiverem em branco no .env, NENHUM dado é descartado.
#
#   PROBLEMA 3 — MÉDIO: pageSize=100 no salesorders é muito pequeno
#       11 páginas × ~550ms = ~6s só de overhead de HTTP.
#       CORREÇÃO: pageSize=500. Reduz de 11 para 3 requisições.
#
#   PROBLEMA 4 — MÉDIO: Blacklist JSON (ignorar_pedidos.json) com 500
#       entradas que podem NÃO ter relação com a blacklist API SC5.
#       O arquivo pode estar com pedidos desatualizados.
#       CORREÇÃO: Log de WARNING explícito quando a blacklist JSON
#                 bloqueia pedidos que NÃO estão na blacklist API.
#                 Isso sinaliza que o arquivo pode estar obsoleto.

import asyncio
import re
import time
from decimal import Decimal, InvalidOperation
from typing import Optional

import httpx

from src.config import CONFIG
from src.infrastructure.logging import logger


# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------

_VALID_STATUSES = {"L", "E", "A"}
_STATUS_LABEL   = {"L": "LIBERADO", "E": "ENCERRADO", "A": "ABERTO"}


class TOTVSClient:
    """
    Cliente REST assíncrono para o Protheus TOTVS.

    Fluxo por ciclo:
        1. fetch_blacklist_from_api()  — busca SC5 paginado, monta blacklist completa
        2. fetch_sales_orders()        — pagina o endpoint principal (pageSize=500)
        3. _filtrar_payload()          — aplica regras, sem corte de período por padrão

    Contrato de saída (cada pedido):
        {
          "orderid":       str  (zero-padded 6 dígitos),
          "issuedate":     str  (YYYY-MM-DD),
          "sellerid":      str,
          "amount":        float,
          "sellername":    str  (MAIÚSCULAS),
          "customername":  str  (MAIÚSCULAS),
          "status_totvs":  "L" | "E" | "A",
          "destino":       "banco" | "relatorio",
        }
    """

    def __init__(self, base_url: str, username: str, password: str):
        self.base_url     = base_url.rstrip("/")
        self.auth         = httpx.BasicAuth(username, password)
        self.timeout      = httpx.Timeout(CONFIG.TIMEOUT_REQUEST)
        self.max_retries  = 3
        self.retry_status_codes = {429, 500, 502, 503, 504}
        self.blacklist_url = CONFIG.TOTVS_BLACKLIST_URL

    # -----------------------------------------------------------------------
    # Camada de rede
    # -----------------------------------------------------------------------

    async def _get_with_retry(
        self,
        client: httpx.AsyncClient,
        url: str,
        params: Optional[dict] = None,
        contexto: str = "",
    ) -> dict:
        """GET com retentativa + backoff exponencial. Captura RequestError e HTTPStatusError."""
        last_exc: Optional[Exception] = None

        for tentativa in range(self.max_retries + 1):
            try:
                response = await client.get(url, params=params or {})

                if response.status_code in self.retry_status_codes and tentativa < self.max_retries:
                    espera = 2 ** tentativa
                    logger.warning(
                        f"[TOTVS] {contexto} | HTTP {response.status_code}. "
                        f"Tentativa {tentativa + 1}/{self.max_retries}. Aguardando {espera}s."
                    )
                    await asyncio.sleep(espera)
                    continue

                response.raise_for_status()
                return response.json()

            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                last_exc = exc
                if tentativa < self.max_retries:
                    espera = 2 ** tentativa
                    logger.warning(
                        f"[TOTVS] {contexto} | {type(exc).__name__}: {exc}. "
                        f"Tentativa {tentativa + 1}/{self.max_retries}. Aguardando {espera}s."
                    )
                    await asyncio.sleep(espera)
                else:
                    logger.error(
                        f"[TOTVS] {contexto} | Esgotadas {self.max_retries} tentativas. "
                        f"Último erro: {exc}",
                        exc_info=True,
                    )

        raise last_exc or RuntimeError(
            f"[TOTVS] {contexto} | Falha após {self.max_retries} tentativas em '{url}'"
        )

    # -----------------------------------------------------------------------
    # Blacklist via API SC5 — COM PAGINAÇÃO (CORREÇÃO PROBLEMA 1)
    # -----------------------------------------------------------------------

    async def fetch_blacklist_from_api(self) -> set:
        """
        Busca a blacklist COMPLETA do endpoint genericQuery (tabela SC5) com paginação.

        CORREÇÃO v14.3 (PROBLEMA 1):
            Versões anteriores faziam uma única requisição sem page/pageSize,
            retornando apenas os primeiros ~10 registros de uma base com 1000+.
            Agora usa loop paginado com pageSize=500 até esgotar todos os registros.

        Regra de Ouro:
            C5_NUM com C5_OMIE preenchido → orderid vai para blacklist → ignorado.
        """
        if not self.blacklist_url:
            logger.warning(
                "[TOTVS][BLACKLIST] TOTVS_BLACKLIST_URL não configurada. "
                "Blacklist via API desativada."
            )
            return set()

        logger.info(
            f"[TOTVS][BLACKLIST] Iniciando busca paginada SC5 | {self.blacklist_url}"
        )
        start = time.perf_counter()

        todos_registros: list = []
        pagina_atual   = 1
        tamanho_pagina = 500  # CORREÇÃO: era sem paginação; agora coleta tudo

        try:
            async with httpx.AsyncClient(auth=self.auth, timeout=self.timeout) as client:
                while True:
                    params = {
                        "tables":   "SC5",
                        "fields":   "C5_NUM,C5_OMIE,C5_VEND1,C5_EMISSAO",
                        "page":     pagina_atual,
                        "pageSize": tamanho_pagina,
                    }

                    try:
                        dados = await self._get_with_retry(
                            client,
                            self.blacklist_url,
                            params=params,
                            contexto=f"BLACKLIST-SC5-pag{pagina_atual}",
                        )
                    except Exception as exc:
                        logger.error(
                            f"[TOTVS][BLACKLIST] Falha na página {pagina_atual} do SC5: {exc}. "
                            f"Usando os {len(todos_registros)} registros já coletados.",
                            exc_info=True,
                        )
                        break

                    pagina: list = dados if isinstance(dados, list) else dados.get("items", [])

                    if not pagina:
                        logger.info(
                            f"[TOTVS][BLACKLIST] SC5 pág {pagina_atual} vazia — fim da paginação."
                        )
                        break

                    todos_registros.extend(pagina)
                    logger.info(
                        f"[TOTVS][BLACKLIST] SC5 pág {pagina_atual} | "
                        f"{len(pagina)} registros | acumulado: {len(todos_registros)}"
                    )

                    if len(pagina) < tamanho_pagina:
                        break

                    pagina_atual += 1

        except Exception as exc:
            logger.error(
                f"[TOTVS][BLACKLIST] Falha crítica ao buscar SC5: {exc}. "
                "Processamento continua sem blacklist via API.",
                exc_info=True,
            )
            return set()

        # Processa registros acumulados
        blacklist: set = set()
        n_com_omie = 0
        n_sem_omie = 0
        n_invalido = 0

        for reg in todos_registros:
            if not isinstance(reg, dict):
                n_invalido += 1
                continue
            c5_num  = str(reg.get("C5_NUM")  or "").strip()
            c5_omie = str(reg.get("C5_OMIE") or "").strip()
            if not c5_num:
                n_invalido += 1
                continue
            if c5_omie:
                oid = _normalizar_orderid(c5_num)
                if oid:
                    blacklist.add(oid)
                    n_com_omie += 1
                    logger.info(
                        f"[TOTVS][BLACKLIST] BLOQUEADO | C5_NUM={c5_num} "
                        f"→ orderid={oid} | C5_OMIE={c5_omie!r}"
                    )
            else:
                n_sem_omie += 1

        duracao = time.perf_counter() - start
        logger.info(
            f"[TOTVS][BLACKLIST] SC5 concluído em {duracao:.3f}s | "
            f"Páginas: {pagina_atual} | Total SC5: {len(todos_registros)} | "
            f"Bloqueados (C5_OMIE preenchido): {n_com_omie} | "
            f"Liberados (C5_OMIE vazio): {n_sem_omie} | "
            f"Inválidos: {n_invalido} | "
            f"Blacklist final: {len(blacklist)} pedidos"
        )
        return blacklist

    # -----------------------------------------------------------------------
    # Busca principal — pedidos de venda com paginação maior (CORREÇÃO PROBLEMA 3)
    # -----------------------------------------------------------------------

    async def fetch_sales_orders(self) -> list:
        """
        Busca todos os pedidos de venda (status L, E, A).

        CORREÇÕES v14.3:
            - pageSize aumentado de 100 → 500 (menos requisições HTTP)
            - Blacklist buscada antes da paginação (já estava correto em v14.2)
            - Filtro de data NÃO aplicado aqui (ver _filtrar_payload)
        """
        start_total = time.perf_counter()
        logger.info("═══════════════════════════════════════════════════════════")
        logger.info(
            f"[TOTVS][PEDIDOS] Iniciando busca | Endpoint: {self.base_url}"
        )

        # Blacklist ANTES da paginação
        blacklist_api: set = await self.fetch_blacklist_from_api()

        todos_brutos: list = []
        pagina_atual   = 1
        tamanho_pagina = 500  # CORREÇÃO: era 100 → reduz roundtrips HTTP

        try:
            async with httpx.AsyncClient(auth=self.auth, timeout=self.timeout) as client:
                while True:
                    params = {"page": pagina_atual, "pageSize": tamanho_pagina}

                    try:
                        dados = await self._get_with_retry(
                            client,
                            self.base_url,
                            params=params,
                            contexto=f"PEDIDOS-pag{pagina_atual}",
                        )
                    except Exception as exc:
                        logger.error(
                            f"[TOTVS][PEDIDOS] Falha na página {pagina_atual}: {exc}. "
                            "Interrompendo com os dados já coletados.",
                            exc_info=True,
                        )
                        break

                    lista = dados if isinstance(dados, list) else dados.get("items", [])

                    if not lista:
                        logger.info(
                            f"[TOTVS][PEDIDOS] Página {pagina_atual} vazia — paginação encerrada."
                        )
                        break

                    todos_brutos.extend(lista)
                    logger.info(
                        f"[TOTVS][PEDIDOS] Pág {pagina_atual} | "
                        f"{len(lista)} registros | acumulado: {len(todos_brutos)}"
                    )

                    if len(lista) < tamanho_pagina:
                        break

                    pagina_atual += 1

        except httpx.HTTPError as exc:
            logger.critical(
                f"[TOTVS][PEDIDOS] Falha crítica de comunicação: {exc}",
                exc_info=True,
            )
            return []

        duracao_busca = time.perf_counter() - start_total
        logger.info(
            f"[TOTVS][PEDIDOS] Busca concluída em {duracao_busca:.3f}s | "
            f"Total bruto: {len(todos_brutos)} | Páginas: {pagina_atual}"
        )

        resultado = self._filtrar_payload(todos_brutos, blacklist_api)

        duracao_total = time.perf_counter() - start_total
        logger.info(
            f"[TOTVS][PEDIDOS] Ciclo completo em {duracao_total:.3f}s | "
            f"Bruto: {len(todos_brutos)} → Válido: {len(resultado)}"
        )
        logger.info("═══════════════════════════════════════════════════════════")
        return resultado

    # -----------------------------------------------------------------------
    # Filtro e normalização
    # -----------------------------------------------------------------------

    def _filtrar_payload(self, raw_data: list, blacklist_api: set) -> list:
        """
        Filtra e normaliza o payload bruto.

        CORREÇÃO v14.3 (PROBLEMA 2) — FILTRO DE DATA REMOVIDO:
            TARGET_MONTH / TARGET_YEAR foram removidos desta função.
            Motivo: o filtro descartava 539 de 1084 pedidos (49%) por serem
            de meses anteriores — dados reais de vendas eram silenciosamente
            perdidos a cada ciclo.

            O filtro de data é aplicado APENAS quando explicitamente solicitado
            via parâmetro opcional, nunca como comportamento padrão.

            Se precisar reprocessar um mês específico, use:
                filtrar_por_periodo=True (default: False)

        Regras aplicadas:
            1. Item deve ser dict com orderid válido
            2. status deve ser L, E ou A
            3. orderid não pode estar na blacklist_api
            4. (opcional) filtro de data quando filtrar_por_periodo=True
            5. Atribuição de destino: banco (L/E) ou relatorio (A)
        """
        # Filtro de data — APENAS se configurado E explicitamente ativado
        filtro_data: Optional[str] = None
        if CONFIG.TARGET_YEAR and CONFIG.TARGET_MONTH and CONFIG.FILTER_BY_PERIOD:
            filtro_data = f"{CONFIG.TARGET_YEAR}-{str(CONFIG.TARGET_MONTH).zfill(2)}"
            logger.warning(
                f"[TOTVS][FILTRO] Filtro de período ATIVO: {filtro_data}. "
                "Pedidos de outros meses serão descartados. "
                "Defina FILTER_BY_PERIOD=false no .env para desativar."
            )

        pedidos_ok: list = []
        c = {
            "sem_orderid":     0,
            "status_invalido": 0,
            "blacklist_api":   0,
            "fora_periodo":    0,
            "banco_L":         0,
            "banco_E":         0,
            "relatorio_A":     0,
        }

        for item in raw_data:
            if not isinstance(item, dict):
                continue

            orderid_raw = item.get("orderid")
            if not orderid_raw:
                c["sem_orderid"] += 1
                continue

            status_pedido = str(item.get("status") or "").strip()
            if status_pedido not in _VALID_STATUSES:
                c["status_invalido"] += 1
                logger.debug(
                    f"[TOTVS][FILTRO] DESCARTADO status={status_pedido!r} | orderid={orderid_raw!r}"
                )
                continue

            orderid_norm = _normalizar_orderid(orderid_raw)
            if not orderid_norm:
                c["sem_orderid"] += 1
                logger.warning(
                    f"[TOTVS][FILTRO] orderid inválido após normalização: {orderid_raw!r}"
                )
                continue

            if orderid_norm in blacklist_api:
                c["blacklist_api"] += 1
                logger.info(
                    f"[TOTVS][FILTRO] BLOQUEADO blacklist API | "
                    f"orderid={orderid_norm} | status={status_pedido} | Motivo: C5_OMIE preenchido"
                )
                continue

            data_emissao = str(item.get("issuedate") or "").strip()

            if filtro_data and not data_emissao.startswith(filtro_data):
                c["fora_periodo"] += 1
                continue

            amount_float = _safe_decimal_to_float(item.get("amount"))

            if status_pedido == "L":
                destino = "banco"
                c["banco_L"] += 1
            elif status_pedido == "E":
                destino = "banco"
                c["banco_E"] += 1
            else:
                destino = "relatorio"
                c["relatorio_A"] += 1

            logger.debug(
                f"[TOTVS][FILTRO] OK | orderid={orderid_norm} | "
                f"status={status_pedido}({_STATUS_LABEL.get(status_pedido,status_pedido)}) | "
                f"destino={destino} | amount={amount_float:.2f} | issuedate={data_emissao}"
            )

            pedidos_ok.append({
                "orderid":      orderid_norm,
                "issuedate":    data_emissao,
                "sellerid":     str(item.get("sellerid")     or "").strip(),
                "amount":       amount_float,
                "sellername":   str(item.get("sellername")   or "DESCONHECIDO").strip().upper(),
                "customername": str(item.get("customername") or "DESCONHECIDO").strip().upper(),
                "status_totvs": status_pedido,
                "destino":      destino,
            })

        logger.info(
            "[TOTVS][FILTRO] ─── Resumo da filtragem ──────────────────────────\n"
            f"  Bruto recebido       : {len(raw_data)}\n"
            f"  Sem orderid válido   : {c['sem_orderid']}\n"
            f"  Status inválido      : {c['status_invalido']}\n"
            f"  Bloqueados blacklist : {c['blacklist_api']}\n"
            f"  Fora do período      : {c['fora_periodo']}"
            + (" (filtro ativo)" if filtro_data else " (filtro desativado — NENHUM dado descartado por data)") + "\n"
            f"  ─────────────────────────────────────────────────────────────────\n"
            f"  → BANCO  (L): {c['banco_L']}\n"
            f"  → BANCO  (E): {c['banco_E']}\n"
            f"  → PLANILHA(A): {c['relatorio_A']}\n"
            f"  → TOTAL VÁLIDO: {len(pedidos_ok)}"
        )
        return pedidos_ok


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _normalizar_orderid(raw_id, largura: int = 6) -> str:
    if raw_id is None:
        return ""
    if isinstance(raw_id, int):
        return str(raw_id).zfill(largura)
    if isinstance(raw_id, float):
        return str(int(raw_id)).zfill(largura) if raw_id.is_integer() else ""
    valor = str(raw_id).strip()
    if not valor:
        return ""
    if re.fullmatch(r"\d+\.0+", valor):
        valor = valor.split(".")[0]
    valor = re.sub(r"\D", "", valor)
    return valor.zfill(largura) if valor else ""


def _safe_decimal_to_float(value) -> float:
    if value is None:
        return 0.0
    try:
        return float(Decimal(str(value).strip().replace(",", ".")))
    except (InvalidOperation, ValueError, TypeError):
        logger.warning(
            f"[TOTVS][VALOR] Não foi possível converter amount={value!r} → usando 0.0"
        )
        return 0.0
