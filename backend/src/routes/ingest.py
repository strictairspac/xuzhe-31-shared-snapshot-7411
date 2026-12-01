from fastapi import APIRouter, Depends, HTTPException, Query, Response

from src.domain.handoff import current_points, handoff_export
from src.domain.ingest import IngestPayload
from src.encoding import canonical
from src.repositories.ingest import (
    BatchIdentityConflict, BatchRejected, get_batch, ingest_batch, list_batches_overview,
)
from src.security.access import Actor, actor, can_write


router = APIRouter(prefix="/api/ingest", tags=["field-ingest"])


@router.post("/batches", status_code=201)
def submit(body: IngestPayload, current: Actor = Depends(can_write)):
    try:
        outcome = ingest_batch(body, current.email)
    except BatchIdentityConflict as error:
        raise HTTPException(
            status_code=409,
            detail={
                "reason": "同批号已入库但内容不一致，原批号整批退回",
                "existing_batch_no": error.existing["batch_no"],
                "existing_status": error.existing["status"],
            },
        )
    except BatchRejected as error:
        raise HTTPException(status_code=422, detail={"reason": error.reason})
    batch = outcome["batch"]
    status_code = 200 if outcome["idempotent"] else 201
    return Response(
        content=canonical({
            "idempotent": outcome["idempotent"],
            "batch_no": batch["batch_no"],
            "status": batch["status"],
            "inserted_events": batch["inserted_events"],
            "skipped_duplicates": batch["skipped_duplicates"],
        }),
        media_type="application/json",
        status_code=status_code,
    )


@router.get("/batches", dependencies=[Depends(actor)])
def batches(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    items = list_batches_overview(limit, offset)
    return {"items": items, "limit": limit, "offset": offset}


@router.get("/batches/{batch_no}", dependencies=[Depends(actor)])
def batch(batch_no: str):
    value = get_batch(batch_no)
    if value is None:
        raise HTTPException(404, "Ingest batch not found")
    return value


@router.get("/points", dependencies=[Depends(actor)])
def points():
    return {"items": current_points()}


@router.post("/handoff")
def handoff(current: Actor = Depends(can_write)):
    return handoff_export(current.email)
