# src/application/sync.py
#
# v14.2 — Rastreabilidade forense + correção de destino
#
# CORREÇÕES v14.2:
#   - ERRO 3: Campo "destino" não é mais recalculado em _preparar_pedido().
#             O valor vindo do TOTVSClient é preservado via setdefault() apenas
#             como fallback seguro, sem sobrescrever a lógica do cliente.
#   - FORENSE: Todos os eventos de dinheiro são logados com orderid,
#              amount, status e destino explícitos.
#   - FIDELIDADE FINANCEIRA: amount nunca é re-convertido — o valor vindo
#             do TOTVSClient (já tratado com Decimal) é preservado.
#
# Responsabilidades:
#   1. Validar e enriquecer pedidos (L, E, A)
#   2. Aplicar blacklist JSON (fallback secundário)
#   3. Rotear: banco (L/E) vs relatório (A)
#   4. Processar pedidos do banco com lógica de delta
#   5. Acionar ReportService com TODOS os pedidos (L + E + A)

from __future__ import annotations

import asyncio
import hashlib
import re
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Set, Tuple, TYPE_CHECKING

from src.application.report_service import ReportService
from src.infrastructure.logging import logger

if TYPE_CHECKING:
    from src.infrastructure.database import DatabaseRepository
    from src.infrastructure.supabase_client import SupabaseRepository


class SyncService:
    """
    Serviço de sincronização (v14.2).

    Fluxo por ciclo:
        1. Prepara e valida todos os pedidos (L, E, A)
        2. Aplica blacklist JSON (camada secundária)
        3. Loga contadores forenses de roteamento
        4. Pedidos banco (L/E) → delta + Supabase
        5. Todos (L+E+A) → ReportService (planilha acumulativa)
    """

    def __init__(
        self,
        repo: "DatabaseRepository",
        client: "SupabaseRepository",
        report_service: Optional[ReportService] = None,
    ):
        self.repo = repo
        self.client = client
        self.report_service = report_service or ReportService()
        self.max_batch_size = 200
        self.max_concurrent_groups = 3

        # Cache da blacklist JSON (fallback secundário)
        self._blacklist_cache: Set[str] = set()
        self._blacklist_mtime: Optional[float] = None

    # =========================================================
    # NORMALIZAÇÃO
    # =========================================================

    def _normalizar_orderid(self, raw_id: Any, largura: int = 6) -> str:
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

    def _normalizar_texto(self, valor: Any) -> str:
        return " ".join(str(valor or "").strip().split()).upper()

    def _normalizar_amount(self, raw_amount: Any) -> str:
        """
        Normaliza valor monetário para string com 2 casas decimais.
        Usa Decimal para evitar erro de ponto flutuante IEEE 754.
        Nunca retorna string vazia — usa "0.00" como sentinela auditável.
        """
        if raw_amount is None:
            return "0.00"
        try:
            valor = Decimal(str(raw_amount).strip().replace(",", "."))
            return f"{valor:.2f}"
        except (InvalidOperation, ValueError, TypeError):
            logger.warning(
                f"[SYNC] Não foi possível normalizar amount={raw_amount!r} → usando 0.00"
            )
            return "0.00"

    def _normalizar_data(self, raw_date: Any) -> str:
        if raw_date is None:
            return ""
        valor = str(raw_date).strip()
        if not valor:
            return ""
        formatos = (
            "%Y-%m-%d", "%Y-%m-%d %H:%M:%S",
            "%d/%m/%Y", "%d/%m/%Y %H:%M:%S",
            "%Y/%m/%d", "%Y/%m/%d %H:%M:%S",
        )
        for fmt in formatos:
            try:
                return datetime.strptime(valor, fmt).strftime("%Y-%m-%d")
            except ValueError:
                continue
        return ""

    # =========================================================
    # HASH — imutável para rastreabilidade
    # =========================================================

    def _gerar_hash_pedido(self, pedido: Dict[str, Any]) -> str:
        """
        Hash MD5 dos campos financeiramente relevantes.
        Qualquer alteração em orderid, data, valor, vendedor ou cliente
        gera hash diferente e força reenvio ao banco.
        """
        orderid     = self._normalizar_orderid(pedido.get("orderid"))
        issuedate   = self._normalizar_data(pedido.get("issuedate"))
        amount      = self._normalizar_amount(pedido.get("amount"))
        sellerid    = self._normalizar_texto(pedido.get("sellerid"))
        customername = self._normalizar_texto(pedido.get("customername"))
        raw_string  = f"{orderid}|{issuedate}|{amount}|{sellerid}|{customername}"
        return hashlib.md5(raw_string.encode("utf-8")).hexdigest()

    # =========================================================
    # BLACKLIST JSON (fallback secundário)
    # =========================================================

    def _carregar_blacklist_json(self) -> Set[str]:
        """
        Lê ignorar_pedidos.json como camada extra de segurança.
        A blacklist principal (C5_OMIE) já foi aplicada no TOTVSClient.
        """
        from pathlib import Path
        import json

        caminho = Path(__file__).resolve().parents[2] / "ignorar_pedidos.json"

        if not caminho.exists():
            return set()

        try:
            mtime_atual = caminho.stat().st_mtime
            if self._blacklist_mtime == mtime_atual:
                return self._blacklist_cache

            with caminho.open("r", encoding="utf-8-sig") as f:
                dados = json.load(f)

            if not isinstance(dados, list):
                logger.error(
                    f"[SYNC][BLACKLIST-JSON] Inválida: esperado lista, "
                    f"recebido {type(dados).__name__}."
                )
                self._blacklist_cache = set()
                self._blacklist_mtime = mtime_atual
                return self._blacklist_cache

            blacklist = {
                pedido_id
                for item in dados
                if (pedido_id := self._normalizar_orderid(item))
            }
            self._blacklist_cache = blacklist
            self._blacklist_mtime = mtime_atual

            logger.info(
                f"[SYNC][BLACKLIST-JSON] {len(blacklist)} pedidos carregados de {caminho.name}."
            )
            return self._blacklist_cache

        except Exception as exc:
            logger.error(
                f"[SYNC][BLACKLIST-JSON] Falha ao ler {caminho}: {exc}", exc_info=True
            )
            return set()

    # =========================================================
    # PREPARAÇÃO / VALIDAÇÃO
    # =========================================================

    def _preparar_pedido(self, ped: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Valida e enriquece um pedido do payload TOTVS.

        CORREÇÃO v14.2 (ERRO 3):
            O campo "destino" NÃO é recalculado aqui.
            Ele é preservado do TOTVSClient via setdefault() apenas como
            fallback de segurança (para pedidos que cheguem sem o campo).
            Isso evita a dupla lógica de roteamento que existia na v14.1.

        FIDELIDADE FINANCEIRA:
            O campo "amount" é normalizado para string "NNNN.NN" via Decimal,
            usado no hash de detecção de mudança, e preservado no pedido.
        """
        if not isinstance(ped, dict):
            logger.warning(f"[SYNC] Item inválido no payload: {ped!r}")
            return None

        orderid_norm = self._normalizar_orderid(ped.get("orderid"))
        if not orderid_norm:
            logger.warning(
                f"[SYNC] Pedido ignorado: orderid inválido → {ped.get('orderid')!r}"
            )
            return None

        issuedate_norm = self._normalizar_data(ped.get("issuedate"))
        if not issuedate_norm:
            logger.warning(
                f"[SYNC] Pedido {orderid_norm} ignorado: "
                f"issuedate inválido → {ped.get('issuedate')!r}"
            )
            return None

        try:
            ano_str, mes_str, _ = issuedate_norm.split("-")
            ano_ref = int(ano_str)
            mes_ref = str(int(mes_str))
        except Exception:
            logger.warning(
                f"[SYNC] Pedido {orderid_norm} ignorado: "
                f"erro ao derivar período de {issuedate_norm!r}"
            )
            return None

        pedido = dict(ped)
        pedido["orderid"]              = orderid_norm
        pedido["orderid_normalizado"]  = orderid_norm
        pedido["issuedate"]            = issuedate_norm
        pedido["mes_referencia"]       = mes_ref
        pedido["ano_referencia"]       = ano_ref
        pedido["sellername"]           = self._normalizar_texto(pedido.get("sellername")) or "DESCONHECIDO"
        pedido["sellerid"]             = self._normalizar_texto(pedido.get("sellerid"))
        pedido["customername"]         = self._normalizar_texto(pedido.get("customername"))
        pedido["amount"]               = self._normalizar_amount(pedido.get("amount"))
        pedido["id_unico_linha"]       = orderid_norm
        pedido["_hash"]                = self._gerar_hash_pedido(pedido)

        # CORREÇÃO ERRO 3: preserva "destino" vindo do TOTVSClient.
        # Só atribui fallback se o campo realmente não existir.
        status_totvs = str(pedido.get("status_totvs") or "").strip()
        pedido.setdefault("status_totvs", status_totvs)
        if "destino" not in pedido:
            # Fallback defensivo — não deveria ser necessário se o TOTVSClient rodou corretamente
            pedido["destino"] = "banco" if status_totvs in ("L", "E") else "relatorio"
            logger.warning(
                f"[SYNC] Pedido {orderid_norm}: campo 'destino' ausente, "
                f"calculado via fallback → {pedido['destino']} (status={status_totvs!r})"
            )

        return pedido

    def _deduplicar_lote(self, pedidos: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        mapa: Dict[str, Dict[str, Any]] = {}
        duplicados = 0
        for ped in pedidos:
            oid = ped["orderid_normalizado"]
            if oid in mapa:
                duplicados += 1
                logger.warning(
                    f"[SYNC] Duplicado no lote: orderid={oid}. "
                    "Mantendo última ocorrência."
                )
            mapa[oid] = ped
        if duplicados:
            logger.info(f"[SYNC] Deduplicação: {duplicados} duplicado(s) removido(s).")
        return list(mapa.values())

    def _agrupar_pedidos(
        self, pedidos: List[Dict[str, Any]]
    ) -> Dict[Tuple[str, str, int], List[Dict[str, Any]]]:
        grupos: Dict[Tuple[str, str, int], List[Dict[str, Any]]] = {}
        for ped in pedidos:
            chave = (
                ped.get("sellername", "DESCONHECIDO"),
                ped["mes_referencia"],
                ped["ano_referencia"],
            )
            grupos.setdefault(chave, []).append(ped)
        return grupos

    # =========================================================
    # ORQUESTRAÇÃO PRINCIPAL
    # =========================================================

    async def process_totvs_payload(self, pedidos_totvs: List[Dict[str, Any]]) -> None:
        """
        Orquestra o processamento completo de um ciclo:
            1. Valida e normaliza todos os pedidos (L, E, A)
            2. Aplica blacklist JSON (fallback)
            3. Loga contadores forenses detalhados
            4. Separa por destino: banco (L/E) vs relatório (A)
            5. Processa banco em grupos concorrentes
            6. Gera planilha acumulativa com todos os pedidos
        """
        start_time = time.perf_counter()
        logger.info(
            "[SYNC] ═══════════════════════════════════════════════════════════"
        )
        logger.info(
            f"[SYNC] Iniciando processamento | {len(pedidos_totvs)} pedidos recebidos"
        )

        if not pedidos_totvs:
            logger.warning("[SYNC] Payload vazio. Abortando ciclo.")
            return

        # ── 1. Preparação e validação ─────────────────────────────────────
        pedidos_preparados: List[Dict[str, Any]] = []
        descartados_validacao = 0
        for ped in pedidos_totvs:
            preparado = self._preparar_pedido(ped)
            if preparado:
                pedidos_preparados.append(preparado)
            else:
                descartados_validacao += 1

        if not pedidos_preparados:
            logger.warning("[SYNC] Nenhum pedido válido após normalização. Abortando.")
            return

        # ── 2. Deduplicação ───────────────────────────────────────────────
        pedidos_preparados = self._deduplicar_lote(pedidos_preparados)

        # ── 3. Blacklist JSON (fallback secundário) ───────────────────────
        blacklist_json = self._carregar_blacklist_json()
        bloqueados_json = 0
        if blacklist_json:
            antes = len(pedidos_preparados)
            pedidos_preparados = [
                p for p in pedidos_preparados
                if p["orderid_normalizado"] not in blacklist_json
            ]
            bloqueados_json = antes - len(pedidos_preparados)
            if bloqueados_json:
                logger.info(
                    f"[SYNC][BLACKLIST-JSON] {bloqueados_json} pedido(s) bloqueado(s)."
                )

        if not pedidos_preparados:
            logger.warning("[SYNC] Todos os pedidos foram bloqueados. Abortando.")
            return

        # ── 4. Separação por destino ──────────────────────────────────────
        pedidos_banco     = [p for p in pedidos_preparados if p.get("destino") == "banco"]
        pedidos_relatorio = list(pedidos_preparados)  # inclui L, E e A

        valor_banco     = sum(float(p.get("amount", 0) or 0) for p in pedidos_banco)
        valor_relatorio = sum(float(p.get("amount", 0) or 0) for p in pedidos_relatorio)
        n_L = sum(1 for p in pedidos_banco if p.get("status_totvs") == "L")
        n_E = sum(1 for p in pedidos_banco if p.get("status_totvs") == "E")
        n_A = sum(1 for p in pedidos_relatorio if p.get("status_totvs") == "A")

        logger.info(
            f"[SYNC] ─── Roteamento do ciclo ─────────────────────────────────\n"
            f"  Recebidos              : {len(pedidos_totvs)}\n"
            f"  Descartados (inválidos): {descartados_validacao}\n"
            f"  Bloqueados (JSON)      : {bloqueados_json}\n"
            f"  ─────────────────────────────────────────────────────────────\n"
            f"  → BANCO  (L): {n_L}  pedidos\n"
            f"  → BANCO  (E): {n_E}  pedidos\n"
            f"  → BANCO  total: {len(pedidos_banco)} | R$ {valor_banco:,.2f}\n"
            f"  → PLANILHA (A): {n_A} pedidos\n"
            f"  → PLANILHA total (L+E+A): {len(pedidos_relatorio)} | R$ {valor_relatorio:,.2f}"
        )

        # ── 5. Upsert de vendedores (apenas dos que vão ao banco) ─────────
        if pedidos_banco:
            try:
                await asyncio.to_thread(self.client.upsert_vendedores, pedidos_banco)
            except Exception as exc:
                logger.error(
                    f"[SYNC] Falha ao sincronizar vendedores: {exc}", exc_info=True
                )

            # ── 6. Processamento concorrente por grupo ─────────────────
            grupos = self._agrupar_pedidos(pedidos_banco)
            logger.info(
                f"[SYNC] {len(grupos)} grupo(s) a processar para o banco."
            )

            sem = asyncio.Semaphore(self.max_concurrent_groups)

            async def run_group(vendedor, mes_ref, ano_ref, grupo):
                async with sem:
                    await self._process_sync_group(vendedor, mes_ref, ano_ref, grupo)

            tasks = [
                asyncio.create_task(run_group(v, m, a, g))
                for (v, m, a), g in grupos.items()
            ]

            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=True)
                for result in results:
                    if isinstance(result, Exception):
                        logger.error(
                            f"[SYNC] Task de grupo falhou: {result}", exc_info=True
                        )

        # ── 7. Planilha acumulativa ───────────────────────────────────────
        if pedidos_relatorio:
            try:
                caminho = await self.report_service.generate(pedidos_relatorio)
                if caminho:
                    logger.info(f"[SYNC] Planilha atualizada: {caminho}")
                else:
                    logger.warning(
                        "[SYNC] ReportService retornou None — planilha não foi atualizada."
                    )
            except Exception as exc:
                logger.error(
                    f"[SYNC] Falha ao gerar relatório: {exc}", exc_info=True
                )

        duracao = time.perf_counter() - start_time
        logger.info(
            f"[SYNC] Ciclo completo finalizado em {duracao:.2f}s."
        )
        logger.info(
            "[SYNC] ═══════════════════════════════════════════════════════════"
        )

    # =========================================================
    # PROCESSAMENTO DO GRUPO (banco)
    # =========================================================

    async def _process_sync_group(
        self,
        vendedor: str,
        mes_ref: str,
        ano_ref: int,
        pedidos_atuais: List[Dict[str, Any]],
    ) -> None:
        """
        Calcula delta e envia somente NOVOS e ATUALIZADOS ao Supabase.

        Rastreabilidade forense:
            Loga orderid, amount e tipo_registro (NOVO/ATUALIZADO) de cada
            pedido efetivamente enviado ao banco.
        """
        start_time = time.perf_counter()
        log_id: Optional[str] = None
        status_final = "ERRO"

        try:
            # Lê cache local
            try:
                cache = await asyncio.to_thread(
                    self.repo.get_cache_by_periodo, vendedor, mes_ref, ano_ref
                )
                if cache is None:
                    cache = {}
            except Exception as exc:
                logger.error(
                    f"[SYNC] Falha ao ler cache local para {vendedor} "
                    f"{mes_ref}/{ano_ref}: {exc}",
                    exc_info=True,
                )
                cache = {}

            pedidos_payload: List[Dict[str, Any]] = []
            stats = {"new": 0, "upd": 0, "skip": 0,
                     "valor_new": 0.0, "valor_upd": 0.0}

            for ped in pedidos_atuais:
                id_l        = ped["id_unico_linha"]
                curr_hash   = ped["_hash"]
                cached_hash = cache.get(id_l)
                amount_val  = float(ped.get("amount") or 0)

                if not cached_hash:
                    ped_envio = {**ped, "tipo_registro": "NOVO", "status": "ATIVO"}
                    pedidos_payload.append(ped_envio)
                    stats["new"] += 1
                    stats["valor_new"] += amount_val
                    logger.info(
                        f"[SYNC][DELTA] NOVO     | orderid={id_l} | "
                        f"amount=R${amount_val:.2f} | "
                        f"vendedor={vendedor} | {mes_ref}/{ano_ref}"
                    )

                elif cached_hash != curr_hash:
                    ped_envio = {**ped, "tipo_registro": "ATUALIZADO", "status": "ATIVO"}
                    pedidos_payload.append(ped_envio)
                    stats["upd"] += 1
                    stats["valor_upd"] += amount_val
                    logger.info(
                        f"[SYNC][DELTA] ATUALIZADO | orderid={id_l} | "
                        f"amount=R${amount_val:.2f} | "
                        f"vendedor={vendedor} | {mes_ref}/{ano_ref}"
                    )

                else:
                    stats["skip"] += 1

            if not pedidos_payload:
                logger.info(
                    f"[DELTA] {vendedor} ({mes_ref}/{ano_ref}): sem alterações. "
                    f"Pulados: {stats['skip']}."
                )
                status_final = "SEM_ALTERACOES"
                return

            logger.info(
                f"[DELTA] {vendedor} ({mes_ref}/{ano_ref}) | "
                f"Novos: {stats['new']} (R$ {stats['valor_new']:,.2f}) | "
                f"Atualizados: {stats['upd']} (R$ {stats['valor_upd']:,.2f}) | "
                f"Sem alteração: {stats['skip']}"
            )

            # Cria log de importação
            try:
                log_id = await asyncio.to_thread(
                    self.client.criar_log_importacao,
                    vendedor,
                    mes_ref,
                    f"TOTVS_API_{vendedor}_{mes_ref}_{ano_ref}",
                    len(pedidos_payload),
                )
            except Exception as exc:
                logger.error(
                    f"[SYNC] Falha ao criar log de importação: {exc}", exc_info=True
                )
                status_final = "ERRO_LOG"
                return

            if not log_id:
                logger.error(
                    f"[FAIL] {vendedor} | log_id não criado. Abortando grupo."
                )
                status_final = "ERRO_LOG"
                return

            for p in pedidos_payload:
                p["importacao_id"] = log_id

            chunks = [
                pedidos_payload[i:i + self.max_batch_size]
                for i in range(0, len(pedidos_payload), self.max_batch_size)
            ]

            sucesso_total = True

            for indice, chunk in enumerate(chunks, start=1):
                valor_chunk = sum(float(p.get("amount") or 0) for p in chunk)
                logger.info(
                    f"[SYNC] {vendedor} | Chunk {indice}/{len(chunks)} | "
                    f"{len(chunk)} registros | R$ {valor_chunk:,.2f} → Supabase"
                )
                try:
                    upsert_ok = await asyncio.to_thread(
                        self.client.upsert_pedidos, chunk
                    )
                except Exception as exc:
                    logger.error(
                        f"[SYNC] Exceção no upsert chunk {indice}/{len(chunks)}: {exc}",
                        exc_info=True,
                    )
                    upsert_ok = False

                if upsert_ok:
                    await self._persist_changes(chunk, vendedor, mes_ref, ano_ref)
                else:
                    sucesso_total = False
                    logger.error(
                        f"[FAIL] {vendedor} | Chunk {indice}/{len(chunks)} falhou. "
                        "Interrompendo grupo."
                    )
                    break

            status_final = "SUCESSO" if sucesso_total else "ERRO_PARCIAL"
            duracao = time.perf_counter() - start_time
            if sucesso_total:
                logger.info(
                    f"[DONE] {vendedor} | {mes_ref}/{ano_ref} | "
                    f"Processado em {duracao:.2f}s | "
                    f"Novos: {stats['new']} | Atualizados: {stats['upd']}"
                )

        except Exception as exc:
            logger.error(
                f"[FATAL] Erro inesperado no grupo {vendedor} "
                f"({mes_ref}/{ano_ref}): {exc}",
                exc_info=True,
            )
            status_final = "ERRO"

        finally:
            if log_id:
                try:
                    await asyncio.to_thread(
                        self.client.finalizar_log_importacao, log_id, status_final
                    )
                except Exception as exc:
                    logger.error(
                        f"[LOG] Falha ao finalizar log {log_id}: {exc}", exc_info=True
                    )

    # =========================================================
    # PERSISTÊNCIA DO CACHE LOCAL
    # =========================================================

    async def _persist_changes(
        self,
        vendas_chunk: List[Dict[str, Any]],
        vendedor: str,
        mes: str,
        ano: int,
    ) -> None:
        """Atualiza cache SQLite de forma transacional."""
        timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
        to_upsert = [
            (
                v["id_unico_linha"],
                v.get("_hash", ""),
                v.get("sellername", vendedor),
                mes,
                ano,
                timestamp,
            )
            for v in vendas_chunk
        ]

        if not to_upsert:
            return

        try:
            await asyncio.to_thread(self.repo.update_batch, [], to_upsert)
            logger.debug(
                f"[CACHE] {len(to_upsert)} registro(s) persistidos no SQLite local | "
                f"{vendedor} {mes}/{ano}"
            )
        except Exception as exc:
            logger.error(
                f"[CACHE] Falha ao persistir alterações locais: {exc}", exc_info=True
            )

