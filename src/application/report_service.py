# src/application/report_service.py
#
# v14.2 — Planilha única acumulativa + rastreabilidade forense
#
# CORREÇÕES v14.2:
#   - ERRO 2: Planilha agora usa nome FIXO (relatorio_pedidos.xlsx).
#             Cada ciclo de polling ATUALIZA a mesma planilha — nunca cria arquivo novo.
#             Pedidos existentes são atualizados (upsert por orderid+status_totvs),
#             novos pedidos são acrescentados.
#   - ERRO 6: Importação duplicada de 'Any' removida.
#   - FORENSE: Cada operação na planilha é logada com contadores detalhados.
#
# Colunas da planilha:
#   pv, data_venda, cliente, vendedor_nome_origem, valor_pedido,
#   mes_referencia, ano_referencia, tipo_registro, status_totvs,
#   tempo_nascimento_ate_A_dias, tempo_A_ate_L_dias,
#   tempo_L_ate_E_dias, tempo_total_ciclo_dias
#
# Dependências:
#   pip install pandas openpyxl

from __future__ import annotations

import asyncio
import time
from datetime import datetime, date
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.config import CONFIG
from src.infrastructure.logging import logger

# ---------------------------------------------------------------------------
# Importação opcional de pandas/openpyxl
# ---------------------------------------------------------------------------
try:
    import pandas as pd
    _PANDAS_AVAILABLE = True
except ImportError:
    _PANDAS_AVAILABLE = False
    logger.warning(
        "[REPORT] pandas não instalado. Relatório desabilitado. "
        "Execute: pip install pandas openpyxl"
    )

# ---------------------------------------------------------------------------
# Constantes de colunas
# ---------------------------------------------------------------------------

_COLUNAS = [
    "pv",
    "data_venda",
    "cliente",
    "vendedor_nome_origem",
    "valor_pedido",
    "mes_referencia",
    "ano_referencia",
    "tipo_registro",
    "status_totvs",
    "tempo_nascimento_ate_A_dias",
    "tempo_A_ate_L_dias",
    "tempo_L_ate_E_dias",
    "tempo_total_ciclo_dias",
]

# Chave de upsert: um pedido pode mudar de status no tempo
# (A → L → E), então cada combinação pv+status_totvs é uma linha única.
_CHAVE_UNICA = ["pv", "status_totvs"]


class ReportService:
    """
    Gera e mantém a planilha consolidada (Excel + CSV) com pedidos A, L e E.

    COMPORTAMENTO ACUMULATIVO (CORREÇÃO ERRO 2):
        - A planilha é sempre a MESMA: relatorio_pedidos.xlsx
        - A cada ciclo, os dados existentes são lidos, os novos pedidos são
          inseridos ou atualizados (upsert por pv + status_totvs), e o arquivo
          é resalvo.
        - Nunca é criado um arquivo novo com timestamp.
        - O arquivo CSV (relatorio_pedidos.csv) acompanha a mesma lógica.

    Rastreabilidade:
        - Cada operação loga: quantos pedidos foram inseridos, atualizados
          e mantidos, além do valor total em R$ de cada lote.
    """

    def __init__(self, reports_dir: Optional[Path] = None):
        self.reports_dir = reports_dir or CONFIG.REPORTS_DIR
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        self.xlsx_path = self.reports_dir / CONFIG.REPORT_FILENAME
        self.csv_path  = self.reports_dir / CONFIG.REPORT_CSV_FILENAME

    # -----------------------------------------------------------------------
    # Ponto de entrada público
    # -----------------------------------------------------------------------

    async def generate(self, pedidos: List[Dict[str, Any]]) -> Optional[Path]:
        """
        Atualiza a planilha acumulativa de forma assíncrona.

        Args:
            pedidos: lista completa (L + E + A) já normalizados pelo SyncService.

        Returns:
            Path do arquivo .xlsx atualizado, ou None em caso de falha.
        """
        if not _PANDAS_AVAILABLE:
            logger.error(
                "[REPORT] pandas não disponível. Instale: pip install pandas openpyxl"
            )
            return None

        if not pedidos:
            logger.warning("[REPORT] Nenhum pedido recebido para atualizar a planilha.")
            return None

        logger.info(
            f"[REPORT] ─── Iniciando atualização da planilha ────────────────\n"
            f"  Arquivo      : {self.xlsx_path}\n"
            f"  Pedidos recebidos neste ciclo: {len(pedidos)}"
        )

        try:
            caminho = await asyncio.to_thread(self._upsert_report, pedidos)
            return caminho
        except Exception as exc:
            logger.error(f"[REPORT] Falha crítica ao atualizar planilha: {exc}", exc_info=True)
            return None

    # -----------------------------------------------------------------------
    # Upsert da planilha (síncrono — roda em thread)
    # -----------------------------------------------------------------------

    def _upsert_report(self, pedidos: List[Dict[str, Any]]) -> Path:
        """
        Lê a planilha existente (se houver), faz upsert dos novos pedidos
        e resalva o arquivo.

        Estratégia de upsert:
            Chave: (pv, status_totvs)
            - Se a chave já existe → atualiza todos os campos
            - Se não existe → insere nova linha

        Rastreabilidade financeira:
            Loga valor total (R$) dos pedidos inseridos e atualizados.
        """
        start = time.perf_counter()

        # ── Monta DataFrame do ciclo atual ────────────────────────────────
        novas_linhas: List[Dict[str, Any]] = []
        erros_montagem = 0

        for ped in pedidos:
            try:
                linha = self._montar_linha(ped)
                novas_linhas.append(linha)
            except Exception as exc:
                erros_montagem += 1
                logger.warning(
                    f"[REPORT] Pedido {ped.get('orderid', '?')} "
                    f"ignorado na planilha: {exc}"
                )

        if not novas_linhas:
            logger.warning("[REPORT] Nenhuma linha válida para escrever na planilha.")
            raise ValueError("Nenhuma linha válida gerada para o relatório.")

        df_novo = pd.DataFrame(novas_linhas, columns=_COLUNAS)

        # ── Lê planilha existente (se houver) ─────────────────────────────
        if self.xlsx_path.exists():
            try:
                df_existente = pd.read_excel(
                    self.xlsx_path,
                    sheet_name="Pedidos",
                    engine="openpyxl",
                    dtype=str,  # Lê tudo como string para preservar zeros à esquerda
                )
                # Garante que todas as colunas esperadas existam
                for col in _COLUNAS:
                    if col not in df_existente.columns:
                        df_existente[col] = None
                df_existente = df_existente[_COLUNAS]
                linhas_antes = len(df_existente)
                logger.info(
                    f"[REPORT] Planilha existente carregada | "
                    f"{linhas_antes} linhas | {self.xlsx_path}"
                )
            except Exception as exc:
                logger.error(
                    f"[REPORT] Não foi possível ler planilha existente ({exc}). "
                    "Iniciando planilha do zero.",
                    exc_info=True,
                )
                df_existente = pd.DataFrame(columns=_COLUNAS)
                linhas_antes = 0
        else:
            df_existente = pd.DataFrame(columns=_COLUNAS)
            linhas_antes = 0
            logger.info("[REPORT] Planilha ainda não existe — será criada agora.")

        # ── Upsert: combina existente + novo ──────────────────────────────
        # Converte chaves para string em ambos para comparação segura
        for key in _CHAVE_UNICA:
            df_existente[key] = df_existente[key].astype(str).str.strip()
            df_novo[key]      = df_novo[key].astype(str).str.strip()

        # Identifica quais linhas do ciclo atual já existem
        chave_existente = set(
            zip(df_existente["pv"], df_existente["status_totvs"])
        )
        chave_nova = list(zip(df_novo["pv"], df_novo["status_totvs"]))

        inseridos   = [ch not in chave_existente for ch in chave_nova]
        atualizados = [ch in chave_existente for ch in chave_nova]

        n_inseridos   = sum(inseridos)
        n_atualizados = sum(atualizados)

        # Valor total dos inseridos (para log forense)
        valor_inseridos = df_novo[pd.Series(inseridos)]["valor_pedido"].apply(
            _coerce_float
        ).sum()
        valor_atualizados = df_novo[pd.Series(atualizados)]["valor_pedido"].apply(
            _coerce_float
        ).sum()

        # Remove as linhas antigas que serão atualizadas
        if n_atualizados:
            chave_atualizar = set(
                zip(
                    df_novo[pd.Series(atualizados)]["pv"],
                    df_novo[pd.Series(atualizados)]["status_totvs"],
                )
            )
            mask_remover = [
                (row["pv"], row["status_totvs"]) in chave_atualizar
                for _, row in df_existente.iterrows()
            ]
            df_existente = df_existente[~pd.Series(mask_remover, index=df_existente.index)]

        # Concatena: existente (sem as atualizadas) + novas + atualizadas
        df_final = pd.concat([df_existente, df_novo], ignore_index=True)

        # Ordena para leitura natural
        status_order = {"A": 0, "L": 1, "E": 2}
        df_final["_sort_status"] = df_final["status_totvs"].map(status_order).fillna(9)
        df_final = df_final.sort_values(
            ["data_venda", "_sort_status", "pv"]
        ).drop(columns=["_sort_status"]).reset_index(drop=True)

        linhas_depois = len(df_final)
        valor_total_planilha = df_final["valor_pedido"].apply(_coerce_float).sum()

        # ── Log forense da operação ───────────────────────────────────────
        logger.info(
            f"[REPORT] ─── Resultado da atualização ──────────────────────────\n"
            f"  Linhas antes         : {linhas_antes}\n"
            f"  Inseridos  (novos)   : {n_inseridos}  | R$ {valor_inseridos:,.2f}\n"
            f"  Atualizados          : {n_atualizados} | R$ {valor_atualizados:,.2f}\n"
            f"  Erros de montagem    : {erros_montagem}\n"
            f"  Linhas depois        : {linhas_depois}\n"
            f"  Valor total planilha : R$ {valor_total_planilha:,.2f}\n"
            f"  ───────────────────────────────────────────────────────────────"
        )

        # ── Salva Excel ───────────────────────────────────────────────────
        self._salvar_excel(df_final, self.xlsx_path)

        # ── Salva CSV de backup ───────────────────────────────────────────
        df_final.to_csv(self.csv_path, index=False, encoding="utf-8-sig", sep=";")
        logger.info(f"[REPORT] CSV de backup salvo: {self.csv_path}")

        duracao = time.perf_counter() - start
        logger.info(
            f"[REPORT] Planilha atualizada em {duracao:.2f}s | "
            f"{linhas_depois} linhas | {self.xlsx_path}"
        )
        return self.xlsx_path

    # -----------------------------------------------------------------------
    # Montagem de uma linha do relatório
    # -----------------------------------------------------------------------

    def _montar_linha(self, ped: Dict[str, Any]) -> Dict[str, Any]:
        """
        Constrói o dicionário de uma linha com métricas de ciclo de vida.

        Fidelidade financeira:
            valor_pedido é convertido via _coerce_float() — lança exceção
            auditável se o valor não puder ser convertido, em vez de silenciar.

        Cálculo de tempo entre status:
            A API TOTVS retorna o status ATUAL do pedido.
            Se a API fornecer campos data_status_a / data_status_l / data_status_e,
            eles são usados diretamente.
            Caso contrário, as colunas ficam como None (planilha pronta para
            receber os dados quando o endpoint de histórico for integrado).
        """
        status = str(ped.get("status_totvs") or "").strip()
        data_emissao = _parse_date(ped.get("issuedate"))

        # Campos de data de transição (opcionais — dependem do endpoint TOTVS)
        data_virou_a = _parse_date(ped.get("data_status_a") or ped.get("data_virou_a"))
        data_virou_l = _parse_date(ped.get("data_status_l") or ped.get("data_virou_l"))
        data_virou_e = _parse_date(ped.get("data_status_e") or ped.get("data_virou_e"))

        # Aproximação conservadora para o status atual
        hoje = date.today()
        if status == "A" and not data_virou_a:
            data_virou_a = data_emissao
        if status == "L" and not data_virou_l:
            data_virou_l = hoje
        if status == "E" and not data_virou_e:
            data_virou_e = hoje

        # Fidelidade financeira: falha explícita se valor inválido
        try:
            valor_pedido = _coerce_float(ped.get("amount"))
        except Exception as exc:
            raise ValueError(
                f"Valor monetário inválido para pedido {ped.get('orderid','?')}: "
                f"amount={ped.get('amount')!r} — {exc}"
            )

        try:
            ano_ref = int(ped.get("ano_referencia") or datetime.now().year)
        except (ValueError, TypeError):
            ano_ref = datetime.now().year

        return {
            "pv":                        str(ped.get("orderid", "") or ""),
            "data_venda":                str(ped.get("issuedate", "") or ""),
            "cliente":                   str(ped.get("customername", "") or ""),
            "vendedor_nome_origem":      str(ped.get("sellername", "") or ""),
            "valor_pedido":              valor_pedido,
            "mes_referencia":            str(ped.get("mes_referencia", "") or ""),
            "ano_referencia":            ano_ref,
            "tipo_registro":             str(ped.get("tipo_registro", "") or "CORRENTE"),
            "status_totvs":              status,
            "tempo_nascimento_ate_A_dias": _dias_entre(data_emissao, data_virou_a),
            "tempo_A_ate_L_dias":          _dias_entre(data_virou_a, data_virou_l),
            "tempo_L_ate_E_dias":          _dias_entre(data_virou_l, data_virou_e),
            "tempo_total_ciclo_dias":      _dias_entre(data_emissao, data_virou_e),
        }

    # -----------------------------------------------------------------------
    # Salvar Excel com formatação
    # -----------------------------------------------------------------------

    @staticmethod
    def _salvar_excel(df: "pd.DataFrame", caminho: Path) -> None:
        """Salva DataFrame como .xlsx com cabeçalho formatado."""
        try:
            from openpyxl.styles import Font, PatternFill, Alignment
            from openpyxl.utils import get_column_letter

            with pd.ExcelWriter(caminho, engine="openpyxl") as writer:
                df.to_excel(writer, index=False, sheet_name="Pedidos")
                ws = writer.sheets["Pedidos"]

                header_fill = PatternFill("solid", fgColor="1F4E79")
                header_font = Font(color="FFFFFF", bold=True)

                for cell in ws[1]:
                    cell.fill = header_fill
                    cell.font = header_font
                    cell.alignment = Alignment(horizontal="center")

                for col_idx, col_name in enumerate(df.columns, start=1):
                    max_len = max(
                        len(str(col_name)),
                        df[col_name].astype(str).str.len().max() if not df.empty else 0,
                    )
                    ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 4, 50)

            logger.info(f"[REPORT] Excel salvo com formatação: {caminho}")

        except ImportError:
            df.to_excel(caminho, index=False, engine="openpyxl")
            logger.warning(
                "[REPORT] openpyxl sem suporte a estilos. Planilha salva sem formatação."
            )


# ---------------------------------------------------------------------------
# Helpers de data e valor
# ---------------------------------------------------------------------------

def _parse_date(raw: Any) -> Optional[date]:
    """Converte valor para date. Retorna None se inválido."""
    if raw is None:
        return None
    valor = str(raw).strip()
    if not valor:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%Y%m%d", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M:%S"):
        try:
            return datetime.strptime(valor, fmt).date()
        except ValueError:
            continue
    return None


def _dias_entre(inicio: Optional[date], fim: Optional[date]) -> Optional[int]:
    """Diferença em dias entre duas datas. Retorna None se alguma ausente."""
    if inicio is None or fim is None:
        return None
    delta = (fim - inicio).days
    return delta if delta >= 0 else None


def _coerce_float(value: Any) -> float:
    """
    Converte valor para float de forma segura.
    Aceita strings numéricas, int, float, Decimal.
    Retorna 0.0 para None.
    Levanta ValueError para valores genuinamente inválidos.
    """
    if value is None:
        return 0.0
    try:
        return float(str(value).replace(",", "."))
    except (ValueError, TypeError) as exc:
        raise ValueError(f"Não foi possível converter {value!r} para float: {exc}")
