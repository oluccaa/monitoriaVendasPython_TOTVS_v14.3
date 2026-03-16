# src/infrastructure/logging.py
#
# v14.2 — Logging forense de alto nível
#
# Filosofia:
#   Todo evento que envolve dinheiro (pedido recebido, filtrado, bloqueado,
#   enviado ao banco, ignorado) deve ser rastreável com:
#     - Timestamp com milissegundos
#     - Nome do arquivo e linha de código
#     - Nome da função
#     - Nível de severidade
#     - Mensagem estruturada
#
#   Rotação: 20 MB × 15 arquivos = até 300 MB de histórico forense.
#
# Níveis usados no sistema:
#   DEBUG    → detalhes internos de filtro (visível só no terminal)
#   INFO     → fluxo normal (terminal + arquivo)
#   WARNING  → algo fora do esperado mas não bloqueante (terminal + arquivo)
#   ERROR    → falha em operação específica, mas o sistema continua (terminal + arquivo)
#   CRITICAL → falha que impede o ciclo inteiro (terminal + arquivo)

import logging
import sys
from logging.handlers import RotatingFileHandler
from src.config import CONFIG

# ==============================================================================
# FORMATO FORENSE — mesmo padrão em terminal e arquivo
# ==============================================================================

# Formato rico: timestamp.ms | nível | arquivo:linha | função | mensagem
_FMT_FORENSE = (
    "[%(asctime)s.%(msecs)03d] "
    "| %(levelname)-8s "
    "| %(filename)s:%(lineno)d "
    "| %(funcName)s() "
    "| %(message)s"
)
_DATE_FMT = "%Y-%m-%d %H:%M:%S"


class ForensicTerminalFormatter(logging.Formatter):
    """
    Formatter colorido para o terminal.
    Cores diferentes por nível facilitam triagem visual rápida.
    Cores ANSI — funcionam em Windows 10+, Linux, macOS.
    """

    _RESET = "\x1b[0m"

    _LEVEL_COLORS = {
        logging.DEBUG:    "\x1b[38;5;244m",   # cinza
        logging.INFO:     "\x1b[32m",          # verde
        logging.WARNING:  "\x1b[33m",          # amarelo
        logging.ERROR:    "\x1b[31m",          # vermelho
        logging.CRITICAL: "\x1b[31;1m",        # vermelho negrito
    }

    def format(self, record: logging.LogRecord) -> str:
        cor = self._LEVEL_COLORS.get(record.levelno, "")
        formatter = logging.Formatter(
            fmt=cor + _FMT_FORENSE + self._RESET,
            datefmt=_DATE_FMT,
        )
        return formatter.format(record)


def setup_logger() -> logging.Logger:
    """
    Configura e retorna o logger singleton forense.

    Saídas:
      1. Terminal (stdout) — colorido, nível DEBUG+
      2. Arquivo rotativo  — sem cor, nível INFO+
         Localização: CONFIG.LOG_FILE  (ex: logs/totvs_sync.log)
         Rotação: 20 MB × 15 arquivos = até 300 MB de histórico
    """
    log = logging.getLogger("AcosVital_TOTVS")
    log.setLevel(logging.DEBUG)

    # Evita handlers duplicados em hot-reload
    if log.hasHandlers():
        log.handlers.clear()

    # ------------------------------------------------------------------
    # 1. Garante estrutura de diretórios
    # ------------------------------------------------------------------
    try:
        CONFIG.LOG_DIR.mkdir(parents=True, exist_ok=True)
    except Exception as exc:
        print(f"[LOGGING] ERRO CRÍTICO: Não foi possível criar pasta de logs: {exc}", file=sys.stderr)

    # ------------------------------------------------------------------
    # 2. Handler de arquivo — rotativo, forense, sem cor
    # ------------------------------------------------------------------
    try:
        file_formatter = logging.Formatter(fmt=_FMT_FORENSE, datefmt=_DATE_FMT)

        file_handler = RotatingFileHandler(
            filename=CONFIG.LOG_FILE,
            maxBytes=20 * 1024 * 1024,   # 20 MB por arquivo
            backupCount=15,               # 15 arquivos = até 300 MB de histórico
            encoding="utf-8",
            delay=True,                   # Cria o arquivo na primeira escrita
        )
        file_handler.setFormatter(file_formatter)
        file_handler.setLevel(logging.INFO)  # Arquivo: INFO e acima
        log.addHandler(file_handler)

    except Exception as exc:
        print(f"[LOGGING] AVISO: Não foi possível configurar log em arquivo: {exc}", file=sys.stderr)

    # ------------------------------------------------------------------
    # 3. Handler de terminal — colorido, DEBUG e acima
    # ------------------------------------------------------------------
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(ForensicTerminalFormatter())
    console_handler.setLevel(logging.DEBUG)
    log.addHandler(console_handler)

    return log


# Singleton — importado em todo o projeto via:
#   from src.infrastructure.logging import logger
logger = setup_logger()