from sqlalchemy import and_, or_, select

from src.constants import Action, LEASE_MS, MAX_ATTEMPTS, Status
from src.database import engine
from src.encoding import checksum, new_id, now_ms
from src.models import inputs, published, results, revisions, runs
from src.repositories.audit import record


public = [column for column in runs.c if column.name not in {"claim", "lease_at_ms"}]


def enqueue(batch_id: str, actor: str):
    row = {
        "id": new_id(), "input_id": batch_id, "actor": actor,
        "status": Status.QUEUED, "attempts": 0, "created_at_ms": now_ms(),
    }
    with engine.begin() as connection:
        connection.execute(runs.insert().values(**row))
        record(connection, actor, Action.QUEUE, row["id"])
    return row


def claim_next():
    with engine.begin() as connection:
        now = now_ms()
        claimable = or_(
            runs.c.status == Status.QUEUED,
            and_(runs.c.status == Status.RUNNING, runs.c.lease_at_ms <= now),
        )
        query = select(runs).where(claimable).order_by(runs.c.created_at_ms, runs.c.id)
        row = connection.execute(query.limit(1).with_for_update(skip_locked=True)).mappings().first()
        if row is None:
            return None
        if row["attempts"] >= MAX_ATTEMPTS:
            connection.execute(runs.update().where(runs.c.id == row["id"]).values(
                status=Status.FAILED, finished_at_ms=now, claim=None, lease_at_ms=None,
                error="Execution lease expired repeatedly",
            ))
            record(connection, row["actor"], Action.COMPLETE, row["id"])
            return None
        claim = new_id()
        connection.execute(runs.update().where(runs.c.id == row["id"]).values(
            status=Status.RUNNING, attempts=row["attempts"] + 1, claim=claim, lease_at_ms=now + LEASE_MS,
        ))
        # A correction is computed from its own revised payload; a run with no
        # revision evaluates the original batch. Getting this wrong would make
        # every correction publish the same result as the batch it corrects.
        payload = connection.execute(
            select(revisions.c.payload).where(revisions.c.run_id == row["id"])
        ).scalar_one_or_none()
        if payload is None:
            payload = connection.execute(
                select(inputs.c.payload).where(inputs.c.id == row["input_id"])
            ).scalar_one()
        return row["id"], claim, row["actor"], payload


def finish(run_id: str, claim: str, actor: str, evidence=None, error=None) -> bool:
    with engine.begin() as connection:
        statement = runs.update().where(
            runs.c.id == run_id, runs.c.claim == claim, runs.c.status == Status.RUNNING,
        ).values(
            status=Status.FAILED if error else Status.SUCCEEDED, finished_at_ms=now_ms(),
            claim=None, lease_at_ms=None, error=error,
        )
        if connection.execute(statement).rowcount != 1:
            return False
        if error is None:
            connection.execute(results.insert().values(
                run_id=run_id, checksum=checksum(evidence), evidence=evidence,
            ))
        record(connection, actor, Action.COMPLETE, run_id)
        return True


def publication(batch_id: str):
    with engine.connect() as connection:
        row = connection.execute(
            select(*published.c, revisions.c.payload)
            .select_from(published.outerjoin(revisions, published.c.revision_id == revisions.c.id))
            .where(published.c.input_id == batch_id)
        ).mappings().first()
        if row is None:
            return None
        value = dict(row)
        if value["revision_id"] is None:
            value["payload"] = connection.execute(
                select(inputs.c.payload).where(inputs.c.id == batch_id)
            ).scalar_one()
        else:
            value["payload"] = connection.execute(
                select(revisions.c.payload).where(revisions.c.id == value["revision_id"])
            ).scalar_one()
        return value


def get_run(run_id: str):
    query = select(*public, results.c.evidence, results.c.checksum).select_from(
        runs.outerjoin(results, runs.c.id == results.c.run_id)
    ).where(runs.c.id == run_id)
    with engine.connect() as connection:
        row = connection.execute(query).mappings().first()
        if row is None:
            return None
        value = dict(row)
        # The run's own evidence appears only when this run succeeded. The
        # batch's currently published result is separate and is served from the
        # last version that actually won, so an unfinished or failed correction
        # does not replace what a query already returns.
        revision = connection.execute(
            select(revisions.c.id, revisions.c.revision_no, revisions.c.is_head)
            .where(revisions.c.run_id == run_id)
        ).mappings().first()
        value["revision"] = dict(revision) if revision else None
        value["published"] = publication(value["input_id"])
        return value


def list_runs(limit: int, offset: int):
    results_query = select(*public).order_by(runs.c.created_at_ms.desc(), runs.c.id.desc())
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(results_query.limit(limit).offset(offset)).mappings()]
