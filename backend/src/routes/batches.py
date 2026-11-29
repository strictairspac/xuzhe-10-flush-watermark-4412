from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response

from src.repositories.batches import create_batch, list_batches, read_batch
from src.repositories.revisions import (
    accept_correction, get_revision, list_revisions, read_publication,
)
from src.schemas.jobs import BatchCreate, CorrectionCreate
from src.security.access import Actor, actor, can_write
from src.services.evidence import make_publication_export
from src.services.profile import describe


router = APIRouter(prefix="/api/batches", tags=["inputs"])


@router.get("", dependencies=[Depends(actor)])
def batches(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    return {"items": list_batches(limit, offset), "limit": limit, "offset": offset}


@router.get("/{batch_id}", dependencies=[Depends(actor)])
def batch(batch_id: UUID):
    value = read_batch(str(batch_id))
    if value is None:
        raise HTTPException(404, "Input batch not found")
    revision = read_publication(value["id"])
    value["published_revision"] = revision
    return value


@router.post("", status_code=201)
def create(body: BatchCreate, current: Actor = Depends(can_write)):
    return create_batch(body.label, body.data.model_dump(mode="json"), current.email)


@router.post("/{batch_id}/revisions", status_code=201)
def correct(
    batch_id: UUID,
    body: CorrectionCreate,
    response: Response,
    current: Actor = Depends(can_write),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    if read_batch(str(batch_id)) is None:
        raise HTTPException(404, "Input batch not found")
    key = body.idempotency_key if body.idempotency_key is not None else idempotency_key
    result = accept_correction(
        str(batch_id), body.data.model_dump(mode="json"), current.email, key,
    )
    if result is None:
        raise HTTPException(404, "Input batch not found")
    if not result["created"]:
        # Same request replayed (e.g. the receipt was lost): report the
        # revision and task that already exist; do not add another one.
        response.status_code = 200
    return result["revision"]


@router.get("/{batch_id}/revisions", dependencies=[Depends(actor)])
def revisions(batch_id: UUID):
    if read_batch(str(batch_id)) is None:
        raise HTTPException(404, "Input batch not found")
    return {"items": list_revisions(str(batch_id))}


@router.get("/{batch_id}/published", dependencies=[Depends(actor)])
def published(batch_id: UUID):
    if read_batch(str(batch_id)) is None:
        raise HTTPException(404, "Input batch not found")
    value = read_publication(str(batch_id))
    if value is None:
        raise HTTPException(409, "No revision has been published for this batch")
    return value


@router.get("/{batch_id}/published/export", dependencies=[Depends(actor)])
def published_export(batch_id: UUID):
    if read_batch(str(batch_id)) is None:
        raise HTTPException(404, "Input batch not found")
    value = read_publication(str(batch_id))
    if value is None:
        raise HTTPException(409, "No revision has been published for this batch")
    return Response(
        make_publication_export(describe(), str(batch_id), value), media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="{batch_id}.json"'},
    )


@router.get("/{batch_id}/revisions/{revision_id}", dependencies=[Depends(actor)])
def revision(batch_id: UUID, revision_id: UUID):
    value = get_revision(str(revision_id))
    if value is None or value["input_id"] != str(batch_id):
        raise HTTPException(404, "Revision not found")
    return value
