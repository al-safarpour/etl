import uuid

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.database import get_db
from app.models import Source
from app.api.models.pipelines import PipelineList
from app.api.models.sources import (
    ColumnList, SchemaList, SourceCreate, SourceOut, SourceTestResult, SourceUpdate, TableDetail, TableList,
)
from app.security import current_tenant
from app.services import pipelines as pipeline_service
from app.services import sources as service

router = APIRouter(prefix="/sources", tags=["sources"])


@router.post("", response_model=SourceOut, status_code=201, summary="Register an Oracle database")
def create_source(body: SourceCreate, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    """Stores the source (password encrypted) and immediately tests connectivity and CDC prerequisites.
    A source that fails the test is kept with its status so it can be corrected with PATCH."""
    return service.to_out(service.create_source(db, tenant, body))


@router.get("", response_model=list[SourceOut], summary="List registered Oracle databases")
def list_sources(db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return [service.to_out(s) for s in db.scalars(select(Source).where(Source.tenant_id == tenant).order_by(Source.name))]


@router.get("/{source_id}", response_model=SourceOut)
def get_source(source_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return service.to_out(service.get_source(db, tenant, source_id))


@router.patch("/{source_id}", response_model=SourceOut)
def update_source(source_id: uuid.UUID, body: SourceUpdate, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return service.to_out(service.update_source(db, service.get_source(db, tenant, source_id), body))


@router.delete("/{source_id}", status_code=204, response_class=Response)
def delete_source(source_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    service.delete_source(db, service.get_source(db, tenant, source_id))


@router.post("/{source_id}/test", response_model=SourceTestResult, summary="Test connectivity and CDC prerequisites")
def test_source(source_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return service.test_source(db, service.get_source(db, tenant, source_id))


@router.get("/{source_id}/schemas", response_model=SchemaList, summary="Eligible application schemas (native Oracle schemas excluded)")
def list_schemas(source_id: uuid.UUID, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return {"items": service.list_schemas(service.get_source(db, tenant, source_id))}


@router.get("/{source_id}/tables", response_model=TableList, summary="Eligible tables of a schema")
def list_tables(
    source_id: uuid.UUID,
    schema: str = Query(description="Exact Oracle schema name, e.g. HR"),
    search: str | None = Query(default=None, description="Case-insensitive substring of the table name"),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    tenant: uuid.UUID = Depends(current_tenant),
):
    items, total = service.list_tables(service.get_source(db, tenant, source_id), schema, search, limit, offset)
    return {"items": items, "total": total, "limit": limit, "offset": offset}


@router.get("/{source_id}/tables/{schema}/{table}", response_model=TableDetail, summary="Table with columns and type recommendations")
def table_detail(source_id: uuid.UUID, schema: str, table: str, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    return service.table_detail(service.get_source(db, tenant, source_id), schema, table)


@router.get("/{source_id}/tables/{schema}/{table}/columns", response_model=ColumnList)
def table_columns(source_id: uuid.UUID, schema: str, table: str, db: Session = Depends(get_db), tenant: uuid.UUID = Depends(current_tenant)):
    detail = service.table_detail(service.get_source(db, tenant, source_id), schema, table)
    return {"source_schema": schema, "source_table": table, "columns": detail["columns"]}


@router.get("/{source_id}/pipelines", response_model=PipelineList, summary="Pipelines of this source")
def source_pipelines(
    source_id: uuid.UUID,
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
    tenant: uuid.UUID = Depends(current_tenant),
):
    service.get_source(db, tenant, source_id)
    items, total = pipeline_service.list_pipelines(db, tenant, source_id, None, limit, offset)
    return {"items": [pipeline_service.to_out(p) for p in items], "total": total, "limit": limit, "offset": offset}
