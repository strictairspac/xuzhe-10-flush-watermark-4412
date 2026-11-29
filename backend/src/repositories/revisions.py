from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from src.constants import Action, Status
from src.database import engine
from src.encoding import checksum, new_id, now_ms
from src.models import inputs, published, results, revisions, runs
from src.repositories.audit import record


def _normal_key(explicit: str | None, payload: dict) -> str:
    """An explicit key wins; otherwise an identical body is its own key."""
    return explicit.strip() if explicit else f"content:{checksum(payload)}"


def _run_view(connection, run_id: str | None) -> dict | None:
    if run_id is None:
        return None
    row = connection.execute(
        select(runs.c.id, runs.c.status, runs.c.attempts, runs.c.created_at_ms,
               runs.c.finished_at_ms, runs.c.error)
        .where(runs.c.id == run_id)
    ).mappings().first()
    return dict(row) if row else None


def _revision_view(connection, row) -> dict:
    value = dict(row)
    value["run"] = _run_view(connection, value.get("run_id"))
    return value


def accept_correction(batch_id: str, payload: dict, owner: str, explicit_key: str | None):
    """Accept one corrected version of a batch.

    Acceptance is serialised per batch by locking the parent row, so every
    revision receives a total acceptance order (`revision_no`) even when the
    requests arrive concurrently. A repeat of the same request (same key) only
    returns the revision and task that already exist.
    """
    key = _normal_key(explicit_key, payload)
    value = checksum(payload)
    try:
        with engine.begin() as connection:
            batch = connection.execute(
                select(inputs.c.id).where(inputs.c.id == batch_id).with_for_update()
            ).first()
            if batch is None:
                return None

            existing = connection.execute(
                select(revisions).where(
                    revisions.c.input_id == batch_id,
                    revisions.c.idempotency_key == key,
                )
            ).mappings().first()
            if existing is not None:
                return {"revision": _revision_view(connection, existing), "created": False}

            latest = connection.execute(
                select(revisions.c.id, revisions.c.revision_no)
                .where(revisions.c.input_id == batch_id)
                .order_by(revisions.c.revision_no.desc())
                .limit(1)
            ).mappings().first()
            number = (latest["revision_no"] if latest else 0) + 1
            stamp = now_ms()
            revision_id, run_id = new_id(), new_id()

            # Exactly one head per batch. Flipping the previous head happens in
            # this same transaction as the new acceptance, so a reader never
            # observes two heads or none.
            connection.execute(
                revisions.update()
                .where(revisions.c.input_id == batch_id, revisions.c.is_head.is_(True))
                .values(is_head=False)
            )
            connection.execute(revisions.insert().values(
                id=revision_id, input_id=batch_id, owner=owner,
                supersedes_revision_id=latest["id"] if latest else None,
                run_id=run_id, idempotency_key=key, checksum=value, payload=payload,
                created_at_ms=stamp, revision_no=number, is_head=True,
            ))
            connection.execute(runs.insert().values(
                id=run_id, input_id=batch_id, actor=owner, status=Status.QUEUED,
                created_at_ms=stamp, attempts=0,
            ))
            record(connection, owner, Action.CORRECTION, revision_id)
            record(connection, owner, Action.QUEUE, run_id)
            row = connection.execute(
                select(revisions).where(revisions.c.id == revision_id)
            ).mappings().one()
            return {"revision": _revision_view(connection, row), "created": True}
    except IntegrityError:
        # A concurrent duplicate slipped past the read (e.g. two app instances):
        # report the one that won rather than creating another revision.
        with engine.connect() as connection:
            row = connection.execute(
                select(revisions).where(
                    revisions.c.input_id == batch_id,
                    revisions.c.idempotency_key == key,
                )
            ).mappings().first()
            if row is None:
                raise
            return {"revision": _revision_view(connection, row), "created": False}


def list_revisions(batch_id: str):
    query = select(revisions).where(revisions.c.input_id == batch_id).order_by(revisions.c.revision_no)
    with engine.connect() as connection:
        return [_revision_view(connection, row) for row in connection.execute(query).mappings()]


def get_revision(revision_id: str):
    with engine.connect() as connection:
        row = connection.execute(
            select(revisions).where(revisions.c.id == revision_id)
        ).mappings().first()
        return _revision_view(connection, row) if row else None


def read_publication(batch_id: str):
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
            # Revision 0 is the original batch payload, which still lives on the batch.
            value["payload"] = connection.execute(
                select(inputs.c.payload).where(inputs.c.id == batch_id)
            ).scalar_one()
        else:
            value["payload"] = connection.execute(
                select(revisions.c.payload).where(revisions.c.id == value["revision_id"])
            ).scalar_one()
        return value


def _write_publication(connection, batch_id, revision_id, run_id, number, value, evidence, stamp):
    current = connection.execute(
        select(published.c.input_id).where(published.c.input_id == batch_id)
    ).first()
    values = {
        "revision_id": revision_id, "run_id": run_id, "revision_no": number,
        "checksum": value, "evidence": evidence, "published_at_ms": stamp,
    }
    if current is None:
        connection.execute(published.insert().values(input_id=batch_id, **values))
    else:
        connection.execute(
            published.update().where(published.c.input_id == batch_id).values(**values)
        )


def publish_run(run_id: str) -> bool:
    """Promote a finished run to the batch head, if it is still allowed to win.

    The batch row lock is the same lock acceptance takes, so the head decision
    cannot change between the check and the switch. Evidence, revision number
    and the owning revision are written in one transaction: a reader never
    sees a result from one version under another version's header.
    """
    with engine.begin() as connection:
        run = connection.execute(
            select(runs.c.input_id, runs.c.actor, runs.c.status)
            .where(runs.c.id == run_id)
        ).mappings().first()
        if run is None or run["status"] != Status.SUCCEEDED:
            return False
        batch_id = run["input_id"]
        locked = connection.execute(
            select(inputs.c.id).where(inputs.c.id == batch_id).with_for_update()
        ).first()
        if locked is None:
            return False
        evidence = connection.execute(
            select(results.c.checksum, results.c.evidence).where(results.c.run_id == run_id)
        ).mappings().first()
        if evidence is None:
            return False

        stamp = now_ms()
        revision = connection.execute(
            select(revisions.c.id, revisions.c.revision_no, revisions.c.is_head,
                   revisions.c.published_at_ms)
            .where(revisions.c.run_id == run_id).with_for_update()
        ).mappings().first()
        if revision is not None:
            # Only the newest accepted revision may publish; a later correction
            # wins even if this one finished first. A revision publishes once.
            if not revision["is_head"] or revision["published_at_ms"] is not None:
                return False
            _write_publication(
                connection, batch_id, revision["id"], run_id, revision["revision_no"],
                evidence["checksum"], evidence["evidence"], stamp,
            )
            connection.execute(revisions.update().where(
                revisions.c.id == revision["id"]
            ).values(published_at_ms=stamp))
        else:
            # The original run may only publish while no correction exists; once
            # a revision has been accepted, only revisions may become the head.
            corrections = connection.scalar(
                select(func.count()).select_from(revisions)
                .where(revisions.c.input_id == batch_id)
            )
            if corrections:
                return False
            _write_publication(
                connection, batch_id, None, run_id, 0,
                evidence["checksum"], evidence["evidence"], stamp,
            )
        record(connection, run["actor"], Action.PUBLISH, batch_id)
        return True


def reconcile_publications(limit: int = 25) -> int:
    """Finish any promotion left pending by an interrupted worker.

    A run may have persisted evidence and succeeded but stopped before the
    publication switch. Recovery re-reads the stored acceptance order and only
    promotes a revision that is still the head, so a correction accepted later
    always outranks an earlier one regardless of which finished first.
    """
    with engine.connect() as connection:
        pending = connection.execute(
            select(revisions.c.run_id)
            .join(runs, runs.c.id == revisions.c.run_id)
            .where(
                revisions.c.is_head.is_(True),
                revisions.c.published_at_ms.is_(None),
                runs.c.status == Status.SUCCEEDED,
            )
            .order_by(revisions.c.revision_no)
            .limit(limit)
        ).scalars().all()
        # An original run (revision 0) that succeeded but was interrupted before
        # promoting still qualifies while the batch has no corrections and has
        # never published anything.
        originals = connection.execute(
            select(runs.c.id)
            .where(
                runs.c.status == Status.SUCCEEDED,
                ~select(revisions.c.id)
                .where(revisions.c.run_id == runs.c.id)
                .exists(),
                ~select(revisions.c.id)
                .where(revisions.c.input_id == runs.c.input_id)
                .exists(),
                ~select(published.c.input_id)
                .where(published.c.input_id == runs.c.input_id)
                .exists(),
            )
            .order_by(runs.c.finished_at_ms.desc())
            .limit(limit)
        ).scalars().all()
    promoted = 0
    for run_id in list(pending) + list(originals):
        if publish_run(run_id):
            promoted += 1
    return promoted
