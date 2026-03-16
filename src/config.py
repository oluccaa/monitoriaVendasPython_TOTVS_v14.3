# src/config.py

import os
from dataclasses import dataclass, field
from pathlib import Path
from dotenv import load_dotenv
from typing import Optional

load_dotenv()


def _safe_int(value: Optional[str]) -> Optional[int]:
    if value and str(value).strip().isdigit():
        return int(str(value).strip())
    return None


@dataclass(frozen=True)
class AppConfig:
    """
    Configuração Centralizada da Aplicação.
    v14.0.0 — Adiciona suporte a Blacklist via API e geração de relatório.
    """

    # --- Identidade ---
    APP_NAME: str = "AcosVital_TOTVS_Sync"
    VERSION: str = "14.3.0"

    # --- Caminhos ---
    BASE_DIR: Path = Path(__file__).parent.parent.resolve()
    DB_PATH: Path = BASE_DIR / "data" / "totvs_cache.db"
    LOG_DIR: Path = BASE_DIR / "logs"
    LOG_FILE: Path = LOG_DIR / "totvs_sync.log"
    REPORTS_DIR: Path = BASE_DIR / "reports"
    # Nome fixo da planilha — sempre atualizada, nunca recriada com timestamp
    REPORT_FILENAME: str = "relatorio_pedidos.xlsx"
    REPORT_CSV_FILENAME: str = "relatorio_pedidos.csv"

    # --- Filtros de Sincronização ---
    TARGET_MONTH: Optional[int] = _safe_int(os.getenv("TARGET_MONTH"))
    TARGET_YEAR: Optional[int] = _safe_int(os.getenv("TARGET_YEAR"))

    # --- Supabase ---
    SUPABASE_URL: str = os.getenv("SUPABASE_URL", "")
    SUPABASE_KEY: str = os.getenv("SUPABASE_KEY", "")

    # --- TOTVS Protheus ---
    TOTVS_URL: str = os.getenv("TOTVS_URL", "")
    TOTVS_USER: str = os.getenv("TOTVS_USER", "")
    TOTVS_PASS: str = os.getenv("TOTVS_PASS", "")

    # --- [NOVO] Blacklist via API ---
    # Endpoint: GET /api/framework/v1/genericQuery?tables=SC5&fields=C5_NUM,C5_OMIE,C5_VEND1,C5_EMISSAO
    # Pedidos com C5_OMIE preenchido são ignorados em todo o processamento.
    TOTVS_BLACKLIST_URL: str = os.getenv("TOTVS_BLACKLIST_URL", "")

    # --- Filtro temporal (opt-in) ---
    # FILTER_BY_PERIOD=true  → usa TARGET_MONTH/TARGET_YEAR para descartar outros períodos
    # FILTER_BY_PERIOD=false → processa TODOS os pedidos retornados pela API (padrão seguro)
    # ATENÇÃO: Deixar true em produção descarta dados históricos reais.
    FILTER_BY_PERIOD: bool = os.getenv("FILTER_BY_PERIOD", "false").strip().lower() == "true"

    # --- Rede e Performance ---
    TIMEOUT_REQUEST: int = _safe_int(os.getenv("API_TIMEOUT")) or 45
    POLLING_INTERVAL: int = _safe_int(os.getenv("POLLING_INTERVAL")) or 60

    def __post_init__(self):
        try:
            self.LOG_DIR.mkdir(parents=True, exist_ok=True)
            self.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
            self.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        except Exception as e:
            print(f"[ERRO CRITICO] Falha ao criar estrutura de diretórios: {e}")


CONFIG = AppConfig()
