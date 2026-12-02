"""initial metadata schema

Revision ID: 0001
Revises:
Create Date: 2026-11-27 11:45:50.370884
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = '0001'
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table('tenants',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('name', sa.String(length=100), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('name')
    )
    op.create_table('api_keys',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('tenant_id', sa.Uuid(), nullable=False),
    sa.Column('key_hash', sa.String(length=64), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['tenant_id'], ['tenants.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('key_hash')
    )
    op.create_table('sources',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('tenant_id', sa.Uuid(), nullable=False),
    sa.Column('name', sa.String(length=64), nullable=False),
    sa.Column('db_name', sa.String(length=128), nullable=False),
    sa.Column('host', sa.String(length=255), nullable=False),
    sa.Column('port', sa.Integer(), nullable=False),
    sa.Column('username', sa.String(length=128), nullable=False),
    sa.Column('password_encrypted', sa.Text(), nullable=False),
    sa.Column('connection_info', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('status', sa.String(length=20), nullable=False),
    sa.Column('last_error', sa.Text(), nullable=True),
    sa.Column('last_checked_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['tenant_id'], ['tenants.id'], ),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('tenant_id', 'name')
    )
    op.create_table('pipelines',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('tenant_id', sa.Uuid(), nullable=False),
    sa.Column('source_id', sa.Uuid(), nullable=False),
    sa.Column('name', sa.String(length=100), nullable=False),
    sa.Column('prefix', sa.String(length=64), nullable=False),
    sa.Column('namespace', sa.String(length=128), nullable=False),
    sa.Column('connector_name', sa.String(length=160), nullable=False),
    sa.Column('selection', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('settings', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('desired_status', sa.String(length=20), nullable=False),
    sa.Column('status', sa.String(length=20), nullable=False),
    sa.Column('status_detail', sa.Text(), nullable=True),
    sa.Column('snapshot_status', sa.String(length=20), nullable=True),
    sa.Column('connector_state', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('owned_topics', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('generation', sa.Integer(), nullable=False),
    sa.Column('status_checked_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('deleted_at', sa.DateTime(timezone=True), nullable=True),
    sa.ForeignKeyConstraint(['source_id'], ['sources.id'], ),
    sa.ForeignKeyConstraint(['tenant_id'], ['tenants.id'], ),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('connector_name'),
    sa.UniqueConstraint('namespace')
    )
    op.create_index('uq_pipeline_tenant_name_active', 'pipelines', ['tenant_id', 'name'], unique=True, postgresql_where=sa.text('deleted_at IS NULL'))
    op.create_table('table_mappings',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('pipeline_id', sa.Uuid(), nullable=False),
    sa.Column('source_schema', sa.String(length=128), nullable=False),
    sa.Column('source_table', sa.String(length=128), nullable=False),
    sa.Column('target_suffix', sa.String(length=128), nullable=False),
    sa.Column('target_view', sa.String(length=255), nullable=False),
    sa.Column('target_table', sa.String(length=255), nullable=False),
    sa.Column('topic', sa.String(length=249), nullable=False),
    sa.Column('primary_keys', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('columns', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('explicit_projection', sa.Boolean(), nullable=False),
    sa.Column('status', sa.String(length=20), nullable=False),
    sa.Column('status_reason', sa.Text(), nullable=True),
    sa.Column('schema_version', sa.Integer(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['pipeline_id'], ['pipelines.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('pipeline_id', 'source_schema', 'source_table'),
    sa.UniqueConstraint('target_table'),
    sa.UniqueConstraint('target_view'),
    sa.UniqueConstraint('topic')
    )
    op.create_table('replication_errors',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('pipeline_id', sa.Uuid(), nullable=False),
    sa.Column('table_mapping_id', sa.Uuid(), nullable=True),
    sa.Column('kind', sa.String(length=40), nullable=False),
    sa.Column('message', sa.Text(), nullable=False),
    sa.Column('topic', sa.String(length=249), nullable=False),
    sa.Column('partition', sa.Integer(), nullable=False),
    sa.Column('kafka_offset', sa.BigInteger(), nullable=False),
    sa.Column('occurrences', sa.Integer(), nullable=False),
    sa.Column('first_seen_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('last_seen_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['pipeline_id'], ['pipelines.id'], ondelete='CASCADE'),
    sa.ForeignKeyConstraint(['table_mapping_id'], ['table_mappings.id'], ondelete='SET NULL'),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('pipeline_id', 'kind', 'topic', 'partition', 'kafka_offset', name='uq_replication_error')
    )
    op.create_table('schema_versions',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('table_mapping_id', sa.Uuid(), nullable=False),
    sa.Column('version', sa.Integer(), nullable=False),
    sa.Column('source_schema', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('mapped_schema', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('schema_hash', sa.String(length=64), nullable=False),
    sa.Column('source_position', sa.String(length=64), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.ForeignKeyConstraint(['table_mapping_id'], ['table_mappings.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('id'),
    sa.UniqueConstraint('table_mapping_id', 'version')
    )
    op.create_table('table_metrics',
    sa.Column('table_mapping_id', sa.Uuid(), nullable=False),
    sa.Column('events_applied', sa.BigInteger(), nullable=False),
    sa.Column('batches_written', sa.BigInteger(), nullable=False),
    sa.Column('failed_batches', sa.BigInteger(), nullable=False),
    sa.Column('last_event_source_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('last_insert_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('window_started_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('window_events', sa.BigInteger(), nullable=False),
    sa.Column('last_window_rate', sa.Double(), nullable=True),
    sa.ForeignKeyConstraint(['table_mapping_id'], ['table_mappings.id'], ondelete='CASCADE'),
    sa.PrimaryKeyConstraint('table_mapping_id')
    )


def downgrade() -> None:
    op.drop_table('table_metrics')
    op.drop_table('schema_versions')
    op.drop_table('replication_errors')
    op.drop_table('table_mappings')
    op.drop_index('uq_pipeline_tenant_name_active', table_name='pipelines', postgresql_where=sa.text('deleted_at IS NULL'))
    op.drop_table('pipelines')
    op.drop_table('sources')
    op.drop_table('api_keys')
    op.drop_table('tenants')
