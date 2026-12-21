# NEWLY ADDED
"""
Cancelling a sync_to_async call must reach the async code its function runs.

The setting is a Django request: sync middleware runs in a thread, through
sync_to_async, and calls an async view through async_to_sync. When the client
disconnects the request is cancelled, and a view that only ends when it is
cancelled (a long poll, for example) must not be left running forever.
"""

import asyncio
import contextvars
import inspect
import multiprocessing
import threading
import time
from unittest import mock

import pytest

from asgiref.sync import (
    AsyncToSync,
    ThreadSensitiveContext,
    async_to_sync,
    markcoroutinefunction,
    sync_to_async,
)


class LongPoll:
    """
    A view that only ends when it is cancelled.

    It gives up after a few seconds, so that a lost cancellation fails the test
    rather than hanging it.
    """

    def __init__(self):
        self.started = threading.Event()
        self.outcome = "not started"

    async def view(self):
        loop = asyncio.get_running_loop()
        start = loop.time()
        self.outcome = "never cancelled"
        self.started.set()
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            # If the loop was not woken up, it only sees this when the sleep ends
            self.outcome = "cancelled" if loop.time() - start < 4.5 else "cancelled too late"
            raise


async def wait_for(event):
    assert await asyncio.to_thread(event.wait, 5)


async def make_nested_call():
    await sync_to_async(lambda: None)()


@pytest.mark.asyncio
async def test_cancel_during_sync_code_reaches_next_async_call_once():
    poll = LongPoll()
    in_middleware = threading.Event()
    disconnected = threading.Event()
    events = []

    async def clean_up():
        await asyncio.sleep(0)
        events.append("cleaned up")

    def middleware():
        in_middleware.set()
        disconnected.wait(5)
        try:
            async_to_sync(poll.view)()
        except asyncio.CancelledError:
            events.append("cancelled")
            raise
        finally:
            async_to_sync(clean_up)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(in_middleware)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        # Sync code cannot be interrupted, so the request does not wait for it
        assert events == []
        disconnected.set()

    # Leaving the context joined the thread. Like a task that asyncio cancels
    # before its first step, the view did not run at all. Only that one call
    # was cancelled.
    assert poll.outcome == "not started"
    assert events == ["cancelled", "cleaned up"]


@pytest.mark.asyncio
async def test_cancel_during_sync_code_is_not_used_up_by_call_that_never_suspends():
    # asyncio delivers a cancellation where a task suspends, so a coroutine
    # that never does would finish as usual and the view would still get stuck.
    poll = LongPoll()
    in_middleware = threading.Event()
    disconnected = threading.Event()

    async def get_cached_user():
        return "user"

    def middleware():
        in_middleware.set()
        disconnected.wait(5)
        async_to_sync(get_cached_user)()
        async_to_sync(poll.view)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(in_middleware)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        disconnected.set()

    assert poll.outcome == "not started"


class AwaitableView:
    """An awaitable that is not a coroutine, so it has nothing to close."""

    def __init__(self, poll):
        self.poll = poll

    def __await__(self):
        return self.poll.view().__await__()


@pytest.mark.asyncio
@pytest.mark.parametrize("make_awaitable", [LongPoll.view, AwaitableView])
async def test_cancel_before_scheduled_view_starts(make_awaitable):
    poll = LongPoll()
    awaitable = make_awaitable(poll)
    view_called = threading.Event()

    def call_view():
        # async_to_sync calls this in the thread, before it schedules the
        # awaitable on the event loop
        view_called.set()
        return awaitable

    markcoroutinefunction(call_view)

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(async_to_sync(call_view))())
        await asyncio.sleep(0)
        # Block the event loop, so that the view's task cannot start first
        assert view_called.wait(5)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert poll.outcome == "not started"
    if asyncio.iscoroutine(awaitable):
        # Closed, so that Python does not warn that it was never awaited
        assert inspect.getcoroutinestate(awaitable) == inspect.CORO_CLOSED


@pytest.mark.asyncio
async def test_cancel_queued_call_never_runs_function():
    busy = threading.Event()
    release = threading.Event()
    ran = []

    def keep_thread_busy():
        busy.set()
        release.wait(5)

    async with ThreadSensitiveContext():
        first = asyncio.create_task(sync_to_async(keep_thread_busy)())
        await wait_for(busy)
        queued = asyncio.create_task(sync_to_async(ran.append)("queued"))
        await asyncio.sleep(0)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        release.set()
        await first

    assert ran == []


async def make_failing_nested_call():
    with pytest.raises(LookupError):
        await sync_to_async({}.__getitem__)("missing")


@pytest.mark.asyncio
@pytest.mark.parametrize("force_new_loop", [False, True])
@pytest.mark.parametrize("nested_call", [make_nested_call, make_failing_nested_call])
async def test_cancel_reaches_view_after_nested_sync_to_async(nested_call, force_new_loop):
    # The nested call runs in the middleware's thread, where it used to replace
    # the record of the tasks to cancel.
    poll = LongPoll()

    def middleware():
        async_to_sync(nested_call, force_new_loop=force_new_loop)()
        async_to_sync(poll.view)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(poll.started)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert poll.outcome == "cancelled"


@pytest.mark.asyncio
async def test_cancel_reaches_view_in_new_loop():
    # The view's loop is asleep in another thread, and has to be woken up.
    poll = LongPoll()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(async_to_sync(poll.view, force_new_loop=True))())
        await wait_for(poll.started)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        # The request waited for the view, as it does in the same loop
        assert poll.outcome == "cancelled"


@pytest.mark.asyncio
async def test_second_cancel_reaches_second_view():
    first, second = LongPoll(), LongPoll()

    async def absorb_cancellation():
        try:
            await first.view()
        except asyncio.CancelledError:
            pass

    def middleware():
        async_to_sync(absorb_cancellation)()
        async_to_sync(second.view)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(first.started)
        request.cancel()
        # The first view handled that one, so the middleware carries on
        await wait_for(second.started)
        assert not request.done()
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert (first.outcome, second.outcome) == ("cancelled", "cancelled")


@pytest.mark.asyncio
async def test_cancel_reaches_view_after_one_that_cancelled_itself():
    poll = LongPoll()

    async def cancel_itself():
        raise asyncio.CancelledError()

    def middleware():
        with pytest.raises(asyncio.CancelledError):
            async_to_sync(cancel_itself)()
        async_to_sync(poll.view)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(poll.started)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert poll.outcome == "cancelled"


@pytest.mark.asyncio
@pytest.mark.parametrize("force_new_loop", [False, True])
@pytest.mark.parametrize("clean_up_started", [False, True])
async def test_repeated_cancel_leaves_clean_up_alone(clean_up_started, force_new_loop):
    # Some callers, such as anyio's cancel scopes, cancel a task again and
    # again until it ends. Once that has ended the view, the middleware is
    # cleaning up, perhaps by sending a Django signal to an async receiver.
    poll = LongPoll()
    cleaning_up = threading.Event()
    release = threading.Event()
    events = []

    async def clean_up():
        if clean_up_started:
            cleaning_up.set()
            await wait_for(release)
        events.append("cleaned up")

    def middleware():
        try:
            async_to_sync(poll.view, force_new_loop=force_new_loop)()
        finally:
            if not clean_up_started:
                cleaning_up.set()
                release.wait(5)
            async_to_sync(clean_up)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(poll.started)
        request.cancel()
        await wait_for(cleaning_up)
        assert not request.done()
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        # The second cancellation only stopped the request from waiting
        assert events == []
        release.set()

    assert poll.outcome == "cancelled"
    assert events == ["cleaned up"]


@pytest.mark.asyncio
async def test_repeated_cancel_too_late_for_view_in_new_loop_leaves_clean_up_alone():
    # The view is already ending when the second cancellation is sent to its
    # loop, so that one is never delivered. It must not be left for the clean up.
    started = threading.Event()
    ending = threading.Event()
    release = threading.Event()
    events = []

    async def view():
        started.set()
        try:
            await asyncio.sleep(5)
        finally:
            ending.set()
            release.wait(5)

    async def clean_up():
        events.append("cleaned up")

    def middleware():
        try:
            async_to_sync(view, force_new_loop=True)()
        finally:
            async_to_sync(clean_up)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(started)
        request.cancel()
        await wait_for(ending)
        request.cancel()
        # Let the request pass the cancellation on
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert events == ["cleaned up"]


@pytest.mark.asyncio
@pytest.mark.parametrize("in_view", [False, True])
async def test_cancel_message_reaches_caller(in_view):
    # Callers, such as anyio, recognise their own cancellation by its message.
    poll = LongPoll()
    in_middleware = threading.Event()
    disconnected = threading.Event()

    def middleware():
        if not in_view:
            in_middleware.set()
            disconnected.wait(5)
        async_to_sync(poll.view)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(poll.started if in_view else in_middleware)
        request.cancel("client disconnected")
        with pytest.raises(asyncio.CancelledError) as raised:
            await request
        disconnected.set()

    error = raised.value
    messages = []
    while error is not None:
        messages += error.args
        error = error.__context__
    assert messages == ["client disconnected"]


def patch_sending_coroutines(after_sending):
    """
    Calls after_sending(loop, result) in the thread that has just sent a
    coroutine to a loop through async_to_sync, with the future it waits for.
    """
    call_soon_threadsafe = asyncio.BaseEventLoop.call_soon_threadsafe

    def patched(loop, callback, *args, **kwargs):
        if getattr(callback, "__name__", None) != "create_task":
            return call_soon_threadsafe(loop, callback, *args, **kwargs)
        result = inspect.getcoroutinelocals(args[0])["call_result"]
        handle = call_soon_threadsafe(loop, callback, *args, **kwargs)
        after_sending(loop, result)
        return handle

    return mock.patch.object(asyncio.BaseEventLoop, "call_soon_threadsafe", patched)


def wait_until_closed(loop):
    deadline = time.monotonic() + 5
    while not loop.is_closed():
        assert time.monotonic() < deadline
        time.sleep(0.001)


@pytest.mark.asyncio
@pytest.mark.filterwarnings("ignore:coroutine .* was never awaited:RuntimeWarning")
@pytest.mark.parametrize("loop_closed_first", [False, True])
async def test_cancel_does_not_wait_for_coroutine_sent_to_ended_loop(loop_closed_first):
    # The view runs in its own loop, and waits for sync code that then calls
    # async_to_sync. That sends its coroutine to the loop just before it ends.
    in_sync_code = threading.Event()
    view_ending = threading.Event()
    coroutine_sent = threading.Event()
    results = []

    def after_sending(loop, result):
        results.append(result)
        coroutine_sent.set()
        if loop_closed_first:
            wait_until_closed(loop)

    def sync_code():
        in_sync_code.set()
        view_ending.wait(5)
        async_to_sync(make_nested_call)()

    async def view():
        try:
            await sync_to_async(sync_code)()
        finally:
            view_ending.set()
            # Block the loop, so that the coroutine does not start
            assert coroutine_sent.wait(5)

    with patch_sending_coroutines(after_sending):
        async with ThreadSensitiveContext():
            request = asyncio.create_task(sync_to_async(async_to_sync(view, force_new_loop=True))())
            await wait_for(in_sync_code)
            request.cancel()
            _, waiting = await asyncio.wait({request}, timeout=5)
            # If the thread is still waiting, let it go, as it would otherwise
            # hang the test suite. This has no effect on a result that arrived.
            for result in results:
                result.cancel()
            assert not waiting
            with pytest.raises(asyncio.CancelledError):
                await request

    assert len(results) == 1


def test_result_that_arrives_before_loop_ends_is_kept():
    # The loop has closed by the time the thread starts to wait for the result,
    # but the coroutine had finished, so its result must not be cancelled.
    finished = threading.Event()
    results = []

    async def coroutine():
        finished.set()
        return "finished"

    def sync_code():
        results.append(async_to_sync(coroutine)())

    async def main():
        # Not awaited, so that it goes on after the loop has ended
        task = asyncio.create_task(sync_to_async(sync_code)())
        await wait_for(finished)
        assert not task.done()

    with patch_sending_coroutines(lambda loop, result: wait_until_closed(loop)):
        async_to_sync(main)()

    assert results == ["finished"]


def test_finished_calls_are_not_kept_for_their_loop():
    async def main():
        loop = asyncio.get_running_loop()
        await sync_to_async(async_to_sync(make_nested_call))()
        # This loop may go on for as long as the program does
        assert not AsyncToSync.loop_results[loop]._results
        return loop

    loop = async_to_sync(main)()
    assert loop not in AsyncToSync.loop_results


@pytest.mark.asyncio
@pytest.mark.filterwarnings("ignore:.* use of fork:DeprecationWarning")
@pytest.mark.skipif("fork" not in multiprocessing.get_all_start_methods(), reason="requires fork")
async def test_cancel_is_not_inherited_by_forked_process():
    fork = multiprocessing.get_context("fork")
    in_middleware = threading.Event()
    disconnected = threading.Event()
    outcomes = {}

    def get_outcome(async_function):
        try:
            async_to_sync(async_function)()
        except asyncio.CancelledError:
            return "cancelled"
        return "finished"

    def child(queue):
        queue.put([get_outcome(make_nested_call), get_outcome(make_nested_call)])

    def middleware():
        in_middleware.set()
        disconnected.wait(5)
        queue = fork.SimpleQueue()
        process = fork.Process(target=child, args=[queue])
        process.start()
        process.join(10)
        if process.is_alive():
            process.terminate()
            outcomes["child"] = "hung"
        else:
            outcomes["child"] = queue.get()
        outcomes["parent"] = get_outcome(make_nested_call)

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(in_middleware)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        disconnected.set()

    assert outcomes == {"child": ["finished", "finished"], "parent": "cancelled"}


@pytest.mark.asyncio
@pytest.mark.parametrize("has_next_view", [False, True])
async def test_cancel_too_late_for_view_in_new_loop(has_next_view):
    # A view in another loop may end before the cancellation gets there. It is
    # then left for the next view, or if there is none, for the request itself.
    poll = LongPoll()
    in_view = threading.Event()
    disconnected = threading.Event()

    async def block_loop():
        in_view.set()
        disconnected.wait(5)

    def middleware():
        async_to_sync(block_loop, force_new_loop=True)()
        if has_next_view:
            async_to_sync(poll.view)()

    async with ThreadSensitiveContext():
        request = asyncio.create_task(sync_to_async(middleware)())
        await wait_for(in_view)
        request.cancel()
        # Let the request pass the cancellation on
        await asyncio.sleep(0)
        disconnected.set()
        with pytest.raises(asyncio.CancelledError):
            await request

    assert poll.outcome == "not started"


@pytest.mark.asyncio
async def test_closed_sync_to_async_ignores_context_of_running_thread():
    # Closing the coroutine ends it while the thread is still running, so the
    # thread's context must not be copied back.
    var = contextvars.ContextVar("var", default="caller")
    started = threading.Event()
    release = threading.Event()

    def work():
        var.set("worker")
        started.set()
        release.wait(5)

    async with ThreadSensitiveContext():
        call = sync_to_async(work)()
        call.send(None)
        assert started.wait(5)
        call.close()
        release.set()
        assert var.get() == "caller"
