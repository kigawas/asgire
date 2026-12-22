# NEWLY ADDED
import asyncio
import contextvars
import multiprocessing
import os
import sys
import threading
import time
from concurrent.futures import Future as _Future
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest

from asgiref.local import Local
from asgiref.sync import (
    AsyncToSync,
    SyncToAsync,
    ThreadSensitiveContext,
    async_to_sync,
    sync_to_async,
)


def test_async_to_sync_decorator_form():
    @async_to_sync(force_new_loop=True)
    async def hello():
        return "hello"

    assert hello() == "hello"


def test_sync_to_async_decorator_form():
    @sync_to_async
    def hello():
        return "hello"

    result = asyncio.run(hello())
    assert result == "hello"


def test_async_to_sync_warns_on_non_async():
    with pytest.warns(match="non-async-marked callable"):
        async_to_sync(lambda: None)


def test_async_to_sync_propagates_coroutine_exception():
    async def boom():
        raise ValueError("async boom")

    with pytest.raises(ValueError, match="async boom"):
        async_to_sync(boom)()


def test_async_to_sync_falls_back_when_main_loop_closes_mid_dispatch():
    # Simulates the parent event loop (found via the SyncToAsync threadlocal)
    # closing between the is_running() check and call_soon_threadsafe:
    # AsyncToSync must fall back to a new loop.
    class FakeLoop:
        def is_running(self):
            return True

        def create_task(self, *args):  # read as the scheduled-callback argument
            return None

        def call_soon_threadsafe(self, *args):
            raise RuntimeError("event loop is closed")

    async def coro():
        return "ok"

    SyncToAsync.threadlocal.main_event_loop = FakeLoop()
    SyncToAsync.threadlocal.main_event_loop_pid = os.getpid()
    try:
        assert AsyncToSync(coro)() == "ok"
    finally:
        del SyncToAsync.threadlocal.main_event_loop
        del SyncToAsync.threadlocal.main_event_loop_pid


@pytest.mark.asyncio
async def test_sync_to_async_reuses_registered_loop_executor():
    # When the running loop has a registered thread executor (as async_to_sync
    # sets up for its new loop) and no parent executor is in context, a
    # thread-sensitive sync_to_async reuses it instead of allocating one.
    loop = asyncio.get_running_loop()
    executor = ThreadPoolExecutor(max_workers=1)
    AsyncToSync.loop_thread_executors[loop] = executor
    try:
        assert await sync_to_async(lambda: "ok")() == "ok"
    finally:
        del AsyncToSync.loop_thread_executors[loop]
        executor.shutdown(wait=False)


@pytest.mark.asyncio
async def test_sync_to_async_deadlock_guard():
    # When the single-thread executor is already in use in this context, a
    # further thread-sensitive sync_to_async refuses rather than deadlocking.
    SyncToAsync.deadlock_context.set(True)
    try:
        with pytest.raises(RuntimeError, match="would deadlock"):
            await sync_to_async(lambda: None)()
    finally:
        SyncToAsync.deadlock_context.set(False)


@pytest.mark.asyncio
async def test_async_to_sync_captures_context_before_resolving():
    # Regression test for a lost-update race: main_wrap must capture the
    # finished context into context[0] BEFORE resolving call_result, because
    # resolving wakes the sync thread parked in __call__, which reads
    # context[0] immediately. A Future that dawdles on the event loop thread
    # after resolving makes the stale read deterministic on unfixed code; on
    # fixed code it only adds latency.

    class SlowResolveFuture(_Future):
        def set_result(self, result):
            super().set_result(result)
            time.sleep(0.01)

    local = Local()
    local.value = "outer"

    async def inner():
        local.value = "inner"

    def sync_code():
        with mock.patch("asgiref.sync.Future", SlowResolveFuture):
            async_to_sync(inner)()
        return local.value

    assert await sync_to_async(sync_code)() == "inner"
    assert local.value == "inner"


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [False, True])
async def test_thread_sensitive_context_exit_waits_without_another_thread(fail):
    # The context waits for sync code that is still running, also after an
    # error, but starts no thread to do so. (django/asgiref#612)
    started = asyncio.Event()
    release = threading.Event()
    about_to_exit = asyncio.Event()
    loop = asyncio.get_running_loop()
    finished = []

    def blocking():
        loop.call_soon_threadsafe(started.set)
        release.wait(5)
        finished.append(threading.current_thread())

    async def scope():
        async with ThreadSensitiveContext():
            tasks.append(asyncio.create_task(sync_to_async(blocking)()))
            await started.wait()
            about_to_exit.set()
            if fail:
                raise ValueError("block failed")

    tasks = []
    threads_before = set(threading.enumerate())
    scope_task = asyncio.create_task(scope())
    # As below, scope_task is waiting in __aexit__ once this returns
    await about_to_exit.wait()
    new_threads = set(threading.enumerate()) - threads_before
    assert not scope_task.done()

    release.set()
    if fail:
        with pytest.raises(ValueError, match="block failed"):
            await scope_task
    else:
        await scope_task
    assert finished == list(new_threads)
    await tasks[0]


def leave_thread_sensitive_context_when_program_exits(report):
    in_block = threading.Event()

    async def main():
        async with ThreadSensitiveContext():
            await sync_to_async(lambda: None)()
            in_block.set()
            while threading.main_thread().is_alive():
                await asyncio.sleep(0.01)
        report("left the block")

    threading.Thread(target=lambda: asyncio.run(main())).start()
    assert in_block.wait(5)


def test_thread_sensitive_context_exit_when_program_exits():
    # The main thread may end before an event loop in another thread does.
    # Executors then take no more calls, but leaving the block must not fail.
    context = multiprocessing.get_context("spawn")
    reports = context.SimpleQueue()
    process = context.Process(target=leave_thread_sensitive_context_when_program_exits, args=(reports.put,))
    process.start()
    process.join(30)
    if process.is_alive():
        process.kill()
        pytest.fail("the process did not exit")
    assert not reports.empty()
    assert reports.get() == "left the block"


@pytest.mark.asyncio
async def test_thread_sensitive_context_exit_when_executor_takes_no_more_calls():
    # The same in this process, where shutting the executor down stands in for
    # the end of the program
    async with ThreadSensitiveContext() as context:
        thread = await sync_to_async(threading.current_thread)()
        SyncToAsync.context_to_thread_executor[context].shutdown()
    assert not thread.is_alive()
    assert SyncToAsync.thread_sensitive_context.get(None) is None


@pytest.mark.asyncio
async def test_executor_context_left_in_another_task_rejects_later_calls():
    # The context cannot be reset from another task, such as one that closes an
    # async generator. Later calls must not silently run in some other thread.
    thread = sync_to_async(threading.current_thread)
    with ThreadPoolExecutor(max_workers=1) as executor:
        context = ThreadSensitiveContext(executor=executor)
        await context.__aenter__()
        assert await thread() is executor.submit(threading.current_thread).result()
        with pytest.raises(ValueError, match="different Context"):
            await asyncio.create_task(context.__aexit__(None, None, None))
        with pytest.raises(RuntimeError, match="has exited"):
            await thread()


@pytest.mark.asyncio
async def test_thread_sensitive_context_exit_cancelled_while_joining():
    # Cancelling the task that is waiting in __aexit__ ends the wait at once.
    # The sync code still finishes, and its thread then ends.
    started = threading.Event()
    release = threading.Event()
    about_to_exit = asyncio.Event()
    work = {}

    def blocking():
        started.set()
        release.wait(5)

    async def scope():
        async with ThreadSensitiveContext():
            work["task"] = asyncio.create_task(sync_to_async(blocking)())
            while not started.is_set():
                await asyncio.sleep(0.01)
            about_to_exit.set()

    threads_before = set(threading.enumerate())
    scope_task = asyncio.create_task(scope())
    # Event.set() wakes this waiter via call_soon, so by the time wait()
    # returns, scope_task has already run through __aexit__'s synchronous
    # prefix (shutting down the executor) and parked at its await.
    await about_to_exit.wait()
    scope_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await scope_task

    new_threads = set(threading.enumerate()) - threads_before
    assert len(new_threads) == 1
    release.set()
    while any(thread.is_alive() for thread in new_threads):
        await asyncio.sleep(0.01)
    await work["task"]


@pytest.mark.asyncio
async def test_sync_to_async_restores_equal_but_distinct_value():
    # An equal value is still a different object: mutations made through the
    # new one must be visible to the caller. (django/asgiref#577)
    var = contextvars.ContextVar("var")
    var.set([])
    replacement = []

    await sync_to_async(var.set)(replacement)
    assert var.get() is replacement


@pytest.mark.asyncio
async def test_sync_to_async_restores_context_when_function_raises():
    var = contextvars.ContextVar("var", default="caller")

    def fail():
        var.set("worker")
        raise ValueError("sync error")

    with pytest.raises(ValueError, match="sync error"):
        await sync_to_async(fail)()
    assert var.get() == "worker"


@pytest.mark.asyncio
async def test_cancelled_sync_to_async_restores_finished_thread_context():
    # The cancellation reaches the view, which ends, and so does the thread:
    # its context must be copied back even though the call was cancelled.
    var = contextvars.ContextVar("var", default="caller")
    started = asyncio.Event()

    async def view():
        var.set("view")
        started.set()
        await asyncio.Event().wait()

    async def request():
        with pytest.raises(asyncio.CancelledError):
            await sync_to_async(async_to_sync(view))()
        return var.get()

    task = asyncio.create_task(request())
    await started.wait()
    task.cancel()
    assert await task == "view"


@pytest.mark.asyncio
async def test_sync_to_async_exception_propagation():
    @sync_to_async
    def fail():
        raise ValueError("sync error")

    with pytest.raises(ValueError, match="sync error"):
        await fail()


@pytest.mark.asyncio
async def test_sync_to_async_preserves_exc_info():
    @sync_to_async
    def check_exc_info():
        return sys.exc_info()

    async def outer():
        try:
            raise RuntimeError("outer")
        except RuntimeError:
            return await check_exc_info()

    exc_info = await outer()
    assert exc_info[0] is RuntimeError
    assert str(exc_info[1]) == "outer"


@pytest.mark.asyncio
async def test_sync_to_async_with_executor():

    executor = ThreadPoolExecutor(max_workers=1)

    @sync_to_async(thread_sensitive=False, executor=executor)
    def hello():
        return "hello"

    result = await hello()
    assert result == "hello"
    executor.shutdown(wait=False)


@pytest.mark.asyncio
async def test_async_to_sync_called_from_async_raises():
    async def coro():
        return "hi"

    with pytest.raises(RuntimeError, match="cannot use AsyncToSync"):
        async_to_sync(coro)()


@pytest.mark.asyncio
async def test_sync_to_async_cancellation():
    # threading.Event is loop-independent, so no reliance on asyncio internals
    started = threading.Event()
    release = threading.Event()

    @sync_to_async(thread_sensitive=False)
    def blocking():
        started.set()
        release.wait(timeout=5)
        return "done"

    task = asyncio.create_task(blocking())
    # Poll the threading.Event from the event loop until the worker starts
    while not started.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # Let the worker thread exit promptly instead of lingering
    release.set()
