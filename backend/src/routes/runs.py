from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from src.repositories.batches import read_batch
from src.repositories.runs import enqueue, get_run, list_runs
from src.schemas.jobs import RunCreate
from src.security.access import Actor, actor, can_write
from src.services.evidence import make_publication_export
from src.services.profile import describe


router = APIRouter(prefix="/api/runs", tags=["runs"])


@router.get("", dependencies=[Depends(actor)])
def index(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    return {"items": list_runs(limit, offset), "limit": limit, "offset": offset}


@router.post("", status_code=202)
def submit(body: RunCreate, current: Actor = Depends(can_write)):
    input_id = str(body.input_id)
    if read_batch(input_id) is None:
        raise HTTPException(404, "Input batch not found")
    return enqueue(input_id, current.email)


def require_run(run_id: UUID):
    row = get_run(str(run_id))
    if row is None:
        raise HTTPException(404, "Run not found")
    return row


@router.get("/{run_id}", dependencies=[Depends(actor)])
def detail(run_id: UUID):
    return require_run(run_id)


@router.get("/{run_id}/export", dependencies=[Depends(actor)])
def export(run_id: UUID):
    """Export what this run's batch currently serves, not this run's raw output.

    Exporting a correction that has not finished (or that lost to a later
    correction) returns the last published version for the batch instead of
    failing, so the read side stays complete across a correction.
    """
    run = require_run(run_id)
    published = run["published"]
    if published is None:
        raise HTTPException(409, "No result has been published for this batch yet")
    return Response(
        make_publication_export(describe(), run["input_id"], published),
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{run_id}.json"'},
    )
