import logging

from src.database import engine
from src.domain.engine import compute
from src.domain.inputs import Payload
from src.encoding import canonical
from src.repositories.revisions import publish_run
from src.repositories.runs import claim_next, finish


logger = logging.getLogger(__name__)


def execute_next() -> bool:
    claimed = claim_next()
    if claimed is None:
        return False
    run_id, claim, actor, payload = claimed
    try:
        evidence = compute(Payload.model_validate(payload), engine)
        canonical(evidence)
    except Exception:
        logger.exception("Domain calculation failed for run %s", run_id)
        finish(run_id, claim, actor, error="Business calculation failed. See worker logs.")
    else:
        if finish(run_id, claim, actor, evidence=evidence):
            # Publishing is a separate, idempotent step. If the process stops
            # between persisting evidence and this call, recovery re-runs it and
            # still respects the accepted correction order.
            try:
                publish_run(run_id)
            except Exception:
                logger.exception("Could not publish run %s; recovery will retry", run_id)
        else:
            logger.warning("Ignoring result for expired claim on %s", run_id)
    return True
