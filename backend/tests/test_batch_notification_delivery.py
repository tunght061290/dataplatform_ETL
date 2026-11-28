"""Exercise the durable Telegram ledger and cross-worker lock on isolated PG."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker
from app.models.pipeline_run import PipelineRun
from app.modules.notifications import operational as op
from app.modules.notifications.schemas import NotificationEvent
from tests.test_batch_completion import seed


@pytest.mark.asyncio
async def test_concurrent_workers_send_once_and_keep_durable_ack(engine, db_session, admin_user, monkeypatch):
    pipe = await seed(db_session, admin_user)
    run = PipelineRun(pipeline_id=pipe.id, run_number=1, status='failed')
    db_session.add(run)
    await db_session.commit()
    monkeypatch.setattr('app.core.database.AsyncSessionLocal', async_sessionmaker(engine, expire_on_commit=False))
    monkeypatch.setattr(op, 'telegram_route_enabled', AsyncMock(return_value=True))
    monkeypatch.setattr(op, 'resolve_telegram_route', AsyncMock(return_value=('fake', 'http://mock', [SimpleNamespace(id='ops', verified=True)])))
    monkeypatch.setattr(op, '_claim_send', AsyncMock(return_value=True))
    entered = asyncio.Event()
    async def send(*args, **kwargs):
        entered.set()
        await asyncio.sleep(.05)
        return 1
    sender = AsyncMock(side_effect=send)
    monkeypatch.setattr(op, 'send_to_destinations', sender)
    event = NotificationEvent(event_type='PIPELINE_FAILED', severity='error',
        resource_type='pipeline', resource_id=str(pipe.id), title='Failure', body='Failure',
        event_metadata={'run_id':str(run.id),'error':'ORA-00028: your session has been killed'})
    first = asyncio.create_task(op.dispatch_operational_event(None, event))
    await entered.wait()
    await op.dispatch_operational_event(None, event)
    await first
    state = await op._load_batch_delivery(event)
    assert state['status'] == 'delivered'
    assert state['delivered_destinations'] == ['ops']
    assert state['attempts'] == 1
    await op.dispatch_operational_event(None, event)
    sender.assert_awaited_once()
