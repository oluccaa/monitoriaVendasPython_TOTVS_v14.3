# monitor_vendas.py

import sys
import time
import os
import signal
import asyncio
from pathlib import Path

BASE_DIR = Path(__file__).parent.resolve()
sys.path.append(str(BASE_DIR))

try:
    from src.config import CONFIG
    from src.infrastructure.logging import logger
    from src.infrastructure.database import DatabaseRepository
    from src.infrastructure.supabase_client import SupabaseRepository
    from src.infrastructure.totvs_client import TOTVSClient
    from src.application.report_service import ReportService
    from src.application.sync import SyncService
    from src.application.poller import TOTVSPoller
except ImportError as e:
    print(f"[ERRO CRITICO DE IMPORTACAO] {e}")
    print("Verifique se 'src', 'src/infrastructure' e 'src/application' possuem __init__.py.")
    sys.exit(1)

# ==============================================================================
# GRACEFUL SHUTDOWN
# ==============================================================================
poller_instance = None


def handle_exit_signal(sig, frame):
    global poller_instance
    if poller_instance:
        logger.info("[SISTEMA] Sinal de desligamento recebido. Parando poller...")
        poller_instance.stop()
    sys.exit(0)


signal.signal(signal.SIGINT, handle_exit_signal)
signal.signal(signal.SIGTERM, handle_exit_signal)


# ==============================================================================
# VALIDAÇÃO DE CONFIGURAÇÃO
# ==============================================================================

def validate_config() -> bool:
    missing = []
    if not CONFIG.TOTVS_URL:
        missing.append("TOTVS_URL")
    if not CONFIG.SUPABASE_URL:
        missing.append("SUPABASE_URL")
    if not CONFIG.SUPABASE_KEY:
        missing.append("SUPABASE_KEY")

    if missing:
        logger.critical(f"[CONFIG] Variáveis ausentes no .env: {', '.join(missing)}")
        return False

    if not CONFIG.TOTVS_BLACKLIST_URL:
        logger.warning(
            "[CONFIG] TOTVS_BLACKLIST_URL não definida. "
            "Blacklist via API desativada. Apenas blacklist JSON (ignorar_pedidos.json) estará ativa."
        )

    return True


# ==============================================================================
# MAIN & BOOTSTRAP
# ==============================================================================

def run_system():
    global poller_instance

    logger.info("===================================================")
    logger.info(f"   [{CONFIG.APP_NAME.upper()} v{CONFIG.VERSION}] - INICIANDO   ")
    logger.info("===================================================")

    if not validate_config():
        return

    # 1. Banco local (cache de delta)
    try:
        CONFIG.DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        repo = DatabaseRepository(CONFIG.DB_PATH)
        logger.info(f"[SQLITE] Cache local: {CONFIG.DB_PATH}")
    except Exception as exc:
        logger.critical(f"[FATAL] Erro ao inicializar banco local: {exc}", exc_info=True)
        return

    # 2. Supabase
    try:
        client = SupabaseRepository()
        logger.info("[SUPABASE] Cliente configurado.")
    except Exception as exc:
        logger.critical(f"[FATAL] Erro ao conectar ao Supabase: {exc}", exc_info=True)
        return

    # 3. TOTVS
    try:
        totvs_client = TOTVSClient(
            base_url=CONFIG.TOTVS_URL,
            username=CONFIG.TOTVS_USER,
            password=CONFIG.TOTVS_PASS,
        )
        logger.info("[TOTVS] Cliente REST configurado.")
    except Exception as exc:
        logger.critical(f"[FATAL] Erro ao configurar cliente TOTVS: {exc}", exc_info=True)
        return

    # 4. Serviços de aplicação
    report_service = ReportService(CONFIG.REPORTS_DIR)
    sync_service = SyncService(repo, client, report_service)

    poller_instance = TOTVSPoller(
        totvs_client=totvs_client,
        sync_service=sync_service,
        interval_seconds=CONFIG.POLLING_INTERVAL,
    )

    # 5. Loop principal
    try:
        logger.info(f"[SISTEMA] Polling a cada {CONFIG.POLLING_INTERVAL}s. Iniciando...")
        asyncio.run(poller_instance.start())
    except Exception as exc:
        logger.critical(f"[SISTEMA] Erro inesperado no loop principal: {exc}", exc_info=True)
        if poller_instance:
            poller_instance.stop()
    finally:
        logger.info("[SISTEMA] Processo finalizado.")


if __name__ == "__main__":
    if os.name == "nt":
        os.system(f"title {CONFIG.APP_NAME}")

    if "--boot" in sys.argv:
        logger.info("[BOOT] Aguardando estabilização de rede (30s)...")
        time.sleep(30)

    run_system()
