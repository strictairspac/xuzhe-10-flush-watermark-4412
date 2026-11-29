import logging
import signal
import threading
from time import monotonic

from src.database import cache, worker_key
from src.repositories.revisions import reconcile_publications
from src.services.execution import execute_next


logger = logging.getLogger(__name__)
RECONCILE_EVERY_S = 5.0


def main():
    stopping = threading.Event()

    def stop(_signal, _frame):
        stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def heartbeat():
        while not stopping.is_set():
            try:
                cache.set(worker_key, "online", ex=12)
            except Exception:
                logger.exception("Heartbeat unavailable")
            stopping.wait(2)

    thread = threading.Thread(target=heartbeat, daemon=True)
    thread.start()
    next_reconcile = 0.0
    try:
        while not stopping.is_set():
            try:
                active = execute_next()
            except Exception:
                logger.exception("Retrying execution loop after service error")
                active = False
            if monotonic() >= next_reconcile:
                next_reconcile = monotonic() + RECONCILE_EVERY_S
                try:
                    # Finish acceptances whose evidence was saved but whose
                    # publication switch was interrupted by a restart.
                    reconcile_publications()
                except Exception:
                    logger.exception("Publication reconciliation failed")
            if not active:
                stopping.wait(0.35)
    finally:
        thread.join(timeout=3)
        try:
            cache.delete(worker_key)
        except Exception:
            logger.exception("Heartbeat will expire automatically")


if __name__ == "__main__":
    main()
