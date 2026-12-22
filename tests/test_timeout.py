# NEWLY ADDED
import asyncio
import sys
import warnings

import pytest

from asgiref.timeout import timeout


@pytest.mark.asyncio
@pytest.mark.skipif(sys.version_info < (3, 11), reason="requires asyncio.timeout")
async def test_timeout_is_deprecated():
    with pytest.warns(DeprecationWarning, match=r"Use asyncio\.timeout\(\) instead") as caught:
        cm = timeout(1)
    # The warning points at the code that has to change
    assert [warning.filename for warning in caught] == [__file__]

    # Still functional whilst deprecated
    async with cm:
        await asyncio.sleep(0)
    assert cm.expired is False


@pytest.mark.asyncio
@pytest.mark.skipif(sys.version_info >= (3, 11), reason="asyncio.timeout exists")
async def test_timeout_is_not_deprecated_without_replacement():
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        timeout(1)


@pytest.mark.asyncio
async def test_sync_context_manager():
    with timeout(1.0):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_async_context_manager():
    async with timeout(1.0):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_timeout_none_disables():
    with timeout(None):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_timeout_fires():
    with pytest.raises(asyncio.TimeoutError):
        with timeout(0.01):
            await asyncio.sleep(10)


@pytest.mark.asyncio
async def test_timeout_zero_fires_immediately():
    with pytest.raises(asyncio.TimeoutError):
        with timeout(0):
            await asyncio.sleep(10)


@pytest.mark.asyncio
async def test_expired_property():
    t = timeout(0.01)
    assert t.expired is False
    with pytest.raises(asyncio.TimeoutError):
        with t:
            await asyncio.sleep(10)
    assert t.expired is True


@pytest.mark.asyncio
async def test_remaining_property():
    t = timeout(10.0)
    with t:
        assert t.remaining is not None
        assert t.remaining > 0
    t2 = timeout(None)
    assert t2.remaining is None


@pytest.mark.asyncio
async def test_deprecated_loop_parameter():
    loop = asyncio.get_running_loop()
    with pytest.warns(DeprecationWarning, match="loop argument"):
        timeout(1.0, loop=loop)


@pytest.mark.asyncio
async def test_cancel_task_noop_when_no_task():
    t = timeout(1.0)
    t._task = None
    # With no task captured, _cancel_task is a no-op and does not mark expired
    t._cancel_task()
    assert t.expired is False


@pytest.mark.asyncio
async def test_timeout_outside_task():
    with pytest.raises(RuntimeError, match="inside a task"):
        # Manually call _do_enter without a running task by clearing current_task
        t = timeout(1.0)
        t._task = None
        t._loop = asyncio.get_running_loop()
        # Force _do_enter to see no current task
        original = asyncio.current_task
        try:
            asyncio.current_task = lambda *a: None  # type: ignore[assignment]
            t._do_enter()
        finally:
            asyncio.current_task = original  # type: ignore[assignment]
