# NEWLY ADDED
"""
A thread that waits in async_to_sync must not wait forever when the user's
event loop ends before the coroutine does.

The thread would never end, which keeps the program from exiting. If it is the
one that thread-sensitive code shares, all such code would then wait as well.
"""

import asyncio
import contextvars
import gc
import multiprocessing
import os
import sys
import threading
import warnings
import weakref
from concurrent.futures import ThreadPoolExecutor, wait
from unittest import mock

import pytest

from asgiref.current_thread_executor import CurrentThreadExecutor
from asgiref.sync import (
    SyncToAsync,
    async_to_sync,
    markcoroutinefunction,
    sync_to_async,
)


def call_with_idle_interval(target, reports, idle_interval, args):
    if idle_interval is not None:
        CurrentThreadExecutor.idle_interval = idle_interval
    target(reports.put, *args)


def run_in_process(target, *args, idle_interval=0.05):
    """
    Runs target(report, *args) in a new process, which must exit by itself.
    Returns what it passed to report().
    """
    context = multiprocessing.get_context("spawn")
    reports = context.SimpleQueue()
    process = context.Process(target=call_with_idle_interval, args=(target, reports, idle_interval, args))
    process.start()
    process.join(30)
    if process.is_alive():
        process.kill()
        process.join(5)
        pytest.fail("the process did not exit")
    assert process.exitcode == 0

    received = []
    while not reports.empty():
        received.append(reports.get())
    return received


def watch_sending(loop):
    """
    Returns an event that is set when a thread has sent something to the loop.
    """
    sent = threading.Event()
    call_soon_threadsafe = loop.call_soon_threadsafe

    def patched(*args, **kwargs):
        handle = call_soon_threadsafe(*args, **kwargs)
        sent.set()
        return handle

    loop.call_soon_threadsafe = patched
    return sent


async def leave_thread_waiting(report, coroutine_started, view_can_end=None, **kwargs):
    """
    Returns while a thread is waiting for a coroutine in this loop, which has
    started or is about to.
    """
    sent = watch_sending(asyncio.get_running_loop())
    started = asyncio.Event()

    async def view():
        started.set()
        await (view_can_end or asyncio.Event()).wait()

    def sync_code():
        try:
            async_to_sync(view)()
        except BaseException as error:
            report(type(error).__name__)
            raise

    task = asyncio.create_task(sync_to_async(sync_code, **kwargs)())
    await asyncio.sleep(0)
    if coroutine_started:
        await started.wait()
    else:
        # Block the loop, so that the coroutine does not start
        assert sent.wait(5)
    assert started.is_set() == coroutine_started
    return task


def end_loop(report, ending, coroutine_started, **kwargs):
    main = leave_thread_waiting(report, coroutine_started, **kwargs)
    if ending == "asyncio.run":
        asyncio.run(main)
        return
    loop = asyncio.new_event_loop()
    loop.run_until_complete(main)
    if ending == "close":
        loop.close()


def end_loop_then_program(report, ending, coroutine_started, thread_sensitive):
    end_loop(report, ending, coroutine_started, thread_sensitive=thread_sensitive)


@pytest.mark.parametrize("thread_sensitive", [True, False])
@pytest.mark.parametrize("coroutine_started", [True, False])
@pytest.mark.parametrize("ending", ["asyncio.run", "close", "stop"])
def test_program_exits_when_loop_ends_before_coroutine(ending, coroutine_started, thread_sensitive):
    reports = run_in_process(end_loop_then_program, ending, coroutine_started, thread_sensitive)
    assert reports == ["CancelledError"]


def wait_until_program_exits():
    # Executors take no more calls from then on
    with ThreadPoolExecutor(max_workers=1) as executor:
        while True:
            try:
                executor.submit(int).result()
            except RuntimeError:
                return


def end_loop_while_program_exits(report, ending):
    in_loop = threading.Event()

    async def main():
        await leave_thread_waiting(report, coroutine_started=True)
        in_loop.set()
        wait_until_program_exits()

    def run_loop():
        loop = asyncio.new_event_loop()
        loop.run_until_complete(main())
        if ending == "close":
            loop.close()

    threading.Thread(target=run_loop).start()
    assert in_loop.wait(5)


@pytest.mark.parametrize("ending", ["close", "stop"])
def test_program_exits_when_loop_ends_after_main_thread(ending):
    assert run_in_process(end_loop_while_program_exits, ending) == ["CancelledError"]


def run_loop_again_while_program_exits(report):
    stopped = threading.Event()

    def run_loop_twice():
        loop = asyncio.new_event_loop()
        view_can_end = asyncio.Event()
        request = loop.run_until_complete(leave_thread_waiting(report, True, view_can_end=view_can_end))
        stopped.set()
        wait_until_program_exits()
        view_can_end.set()
        loop.run_until_complete(request)
        loop.close()
        report("request finished")

    threading.Thread(target=run_loop_twice).start()
    assert stopped.wait(5)


def test_loop_can_be_run_again_soon_after_main_thread_ends():
    assert run_in_process(run_loop_again_while_program_exits, idle_interval=5) == ["request finished"]


def end_loop_then_run_another(report, ending, use_own_executor):
    kwargs = {}
    if use_own_executor:
        kwargs = {"thread_sensitive": False, "executor": ThreadPoolExecutor(max_workers=1)}
    end_loop(report, ending, coroutine_started=False, **kwargs)

    async def main():
        # This needs the thread that was left waiting
        return await asyncio.wait_for(sync_to_async(lambda: "next loop ran", **kwargs)(), 5)

    report(asyncio.run(main()))


@pytest.mark.parametrize("use_own_executor", [False, True])
@pytest.mark.parametrize("ending", ["asyncio.run", "close"])
def test_thread_is_free_for_next_loop(ending, use_own_executor):
    reports = run_in_process(end_loop_then_run_another, ending, use_own_executor, idle_interval=None)
    assert reports == ["CancelledError", "next loop ran"]


def close_loop_with_code_queued_from_another(report):
    loop = asyncio.new_event_loop()
    loop.run_until_complete(leave_thread_waiting(report, coroutine_started=True))

    async def main():
        queued = asyncio.create_task(sync_to_async(lambda: "queued code ran")())
        await asyncio.sleep(0)
        loop.close()
        return await asyncio.wait_for(queued, 5)

    report(asyncio.run(main()))


def test_closed_loop_frees_code_that_is_already_queued():
    reports = run_in_process(close_loop_with_code_queued_from_another)
    assert reports == ["CancelledError", "queued code ran"]


def stop_loop_then_free_view(report):
    loop = asyncio.new_event_loop()
    thread_free = threading.Event()

    def stop_loop():
        loop.call_soon_threadsafe(loop.stop)

    async def view():
        # The loop stops before this can go on
        await sync_to_async(stop_loop)()
        report("view went on")

    def sync_code():
        try:
            async_to_sync(view)()
        except asyncio.CancelledError:
            report("cancelled")
        finally:
            thread_free.set()

    def run_loop():
        loop.create_task(sync_to_async(sync_code, thread_sensitive=False)())
        loop.run_forever()
        loop.close()

    run_loop()
    assert thread_free.wait(5)
    # Nothing refers to the view any more. This closes it in this context, which
    # the next loop starts with.
    gc.collect()

    async def main():
        return await sync_to_async(lambda: "next loop ran")()

    report(asyncio.run(main()))


def test_view_of_closed_loop_does_not_break_next_loop():
    assert run_in_process(stop_loop_then_free_view) == ["cancelled", "next loop ran"]


@pytest.mark.asyncio
async def test_call_that_is_thrown_away_leaves_context_alone():
    # The garbage collector closes a call that its loop never finished, in the
    # context of any code that happens to be running
    variable = contextvars.ContextVar("variable")
    call_is_waiting = threading.Event()

    def sync_code():
        assert call_is_waiting.wait(5)
        variable.set("set by the call")

    call = sync_to_async(sync_code)()
    in_thread = contextvars.copy_context().run(call.send, None)
    call_is_waiting.set()
    await asyncio.wait({in_thread}, timeout=5)
    assert in_thread.done()

    def close_call():
        # As in code that is itself waiting for a thread-sensitive call
        SyncToAsync.deadlock_context.set(True)
        call.close()
        return variable.get("not set"), SyncToAsync.deadlock_context.get()

    assert contextvars.copy_context().run(close_call) == ("not set", True)


def test_call_made_while_closing_a_generator_keeps_its_context_changes():
    # The caller is handling a GeneratorExit, which is also what closes a call
    # that is thrown away, but this call is not
    variable = contextvars.ContextVar("variable")

    def sync_code():
        variable.set("set by the call")

    async def clean_up():
        await sync_to_async(sync_code)()
        return SyncToAsync.deadlock_context.get()

    def generator():
        try:
            yield
        finally:
            results.append(async_to_sync(clean_up)())
            results.append(variable.get("not set"))

    results = []
    response = generator()
    next(response)
    contextvars.copy_context().run(response.close)
    assert results == [False, "set by the call"]


def call_while_own_loop_ends(report):
    """
    Calls async_to_sync when its loop has cancelled all tasks, as part of
    ending, so that nothing cancels the new one.
    """
    in_sync_code = threading.Event()
    loop_ending = threading.Event()
    started = []

    async def never_ends():
        started.append(True)
        await asyncio.Event().wait()

    def sync_code():
        in_sync_code.set()
        loop_ending.wait(5)
        # The first call only gets the cancellation of this function
        for _ in range(2):
            try:
                async_to_sync(never_ends)()
            except asyncio.CancelledError:
                report("cancelled")

    async def generator():
        try:
            yield
        finally:
            # asyncio.run() ends generators after it has cancelled all tasks
            loop_ending.set()
            while not started:
                await asyncio.sleep(0)

    with ThreadPoolExecutor(max_workers=1) as executor:
        generators = []

        async def main():
            generators.append(generator())
            await generators[0].__anext__()
            asyncio.create_task(sync_to_async(sync_code, thread_sensitive=False, executor=executor)())
            await asyncio.sleep(0)
            assert in_sync_code.wait(5)

        async_to_sync(main)()


def test_call_made_while_own_loop_ends():
    assert run_in_process(call_while_own_loop_ends) == ["cancelled", "cancelled"]


@pytest.fixture
def check_often():
    with mock.patch.object(CurrentThreadExecutor, "idle_interval", 0.01):
        yield


@pytest.mark.asyncio
@pytest.mark.usefixtures("check_often")
async def test_result_from_running_loop_is_kept():
    # However long the call takes, and even if the program is exiting
    reports = []
    view_can_end = asyncio.Event()
    with mock.patch.object(threading, "_SHUTTING_DOWN", True):
        request = await leave_thread_waiting(reports.append, True, view_can_end=view_can_end, thread_sensitive=False)
        done, _ = await asyncio.wait({request}, timeout=0.2)
        assert not done
        view_can_end.set()
        await request
    assert reports == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("check_often")
@pytest.mark.parametrize("exiting", [False, True])
async def test_loop_that_is_run_again_after_it_stopped(exiting):
    # While the program is not exiting, this finishes the call. When it is, the
    # thread does not wait that long, but the loop may still be run again, and
    # the coroutine then ends without an error, though nobody wants its result.
    reports = []
    view_can_end = asyncio.Event()

    def run_loop_twice():
        loop = asyncio.new_event_loop()
        request = loop.run_until_complete(leave_thread_waiting(reports.append, True, view_can_end=view_can_end))
        (view_task,) = asyncio.all_tasks(loop) - {request}
        # The shared thread is free once the call has been cancelled
        after_request = SyncToAsync.single_thread_executor.submit(int)
        done, _ = wait({after_request}, timeout=5 if exiting else 0.2)
        assert bool(done) == exiting
        view_can_end.set()
        loop.run_until_complete(asyncio.wait({request, view_task}))
        assert request.cancelled() == exiting
        assert view_task.exception() is None
        loop.close()

    with mock.patch.object(threading, "_SHUTTING_DOWN", exiting):
        await asyncio.to_thread(run_loop_twice)
    assert reports == (["CancelledError"] if exiting else [])


async def check_loop_while_program_exits(run_loop):
    """
    Calls run_loop(loop, future, check) in a thread, with a stopped loop that
    another thread is waiting for, and what that thread uses: the future with
    the result, and the check that it makes every now and then. The thread does
    not make any itself.
    """
    waiting = threading.Event()
    calls = []
    run_until_future = CurrentThreadExecutor.run_until_future

    def patched(executor, future, on_idle=None):
        calls.append((future, on_idle))
        waiting.set()
        run_until_future(executor, future, on_idle)

    def in_thread():
        loop = asyncio.new_event_loop()
        loop.run_until_complete(leave_thread_waiting(lambda error: None, coroutine_started=True))
        assert waiting.wait(5)
        ((future, check),) = calls
        try:
            run_loop(loop, future, check)
        finally:
            # Do not leave the thread waiting if this has failed
            loop.close()
            check()

    with (
        mock.patch.object(CurrentThreadExecutor, "idle_interval", 60),
        mock.patch.object(CurrentThreadExecutor, "run_until_future", patched),
        mock.patch.object(threading, "_SHUTTING_DOWN", True),
    ):
        await asyncio.to_thread(in_thread)


@pytest.mark.asyncio
async def test_stopped_loop_has_until_next_check_to_run_again():
    def run_loop(loop, future, check):
        # It may be run in short steps, so that every check finds it stopped
        for _ in range(3):
            check()
            assert not future.done()
            loop.run_until_complete(asyncio.sleep(0))
        check()
        assert not future.done()
        check()
        assert isinstance(future.exception(0), asyncio.CancelledError)

    await check_loop_while_program_exits(run_loop)


@pytest.mark.asyncio
async def test_blocked_loop_has_not_ended():
    def run_loop(loop, future, check):
        async def block():
            for _ in range(3):
                check()

        loop.run_until_complete(block())
        assert not future.done()

    await check_loop_while_program_exits(run_loop)


@pytest.mark.asyncio
async def test_loop_that_closes_during_check():
    def run_loop(loop, future, check):
        loop.close()
        with mock.patch.object(loop, "is_closed", return_value=False):
            check()
        assert not future.done()
        check()
        assert isinstance(future.exception(0), asyncio.CancelledError)

    await check_loop_while_program_exits(run_loop)


async def cancel_task_before_it_starts(report):
    sent = watch_sending(asyncio.get_running_loop())
    finished = asyncio.Event()

    async def view():
        report("view started")

    async def clean_up():
        await asyncio.sleep(0)
        report("cleaned up")

    def sync_code(loop):
        try:
            async_to_sync(view)()
        except asyncio.CancelledError:
            report("cancelled")
            # The cancellation has been handled, so this runs
            async_to_sync(clean_up)()
        finally:
            loop.call_soon_threadsafe(finished.set)

    request = asyncio.create_task(sync_to_async(sync_code)(asyncio.get_running_loop()))
    await asyncio.sleep(0)
    # Block the loop until the thread has sent it the coroutine, then let it
    # make the task. The task takes its first step after this one's next.
    assert sent.wait(5)
    await asyncio.sleep(0)
    (view_task,) = asyncio.all_tasks() - {asyncio.current_task(), request}
    # asyncio.run() cancels all tasks like this when it ends
    view_task.cancel()
    request.cancel()
    try:
        await request
    except asyncio.CancelledError:
        report("request cancelled")
    await finished.wait()


def cancel_before_start(report):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        asyncio.run(cancel_task_before_it_starts(report))
        # A coroutine that was never awaited is only reported once it is freed
        gc.collect()
    report([str(warning.message) for warning in caught])


def test_task_cancelled_before_it_starts():
    *events, caught = run_in_process(cancel_before_start)
    assert sorted(events) == ["cancelled", "cleaned up", "request cancelled"]
    assert caught == []


@pytest.mark.asyncio
async def test_task_cancelled_before_it_starts_without_coroutine_or_request():
    # async_to_sync also accepts awaitables that are not coroutines. This
    # thread was not started by sync_to_async, so no request is cancelled with
    # the task.
    loop = asyncio.get_running_loop()
    sent = watch_sending(loop)
    finished = asyncio.Event()
    events = []

    class View:
        def __await__(self):
            events.append("view started")
            yield

    def sync_code():
        SyncToAsync.threadlocal.main_event_loop = loop
        SyncToAsync.threadlocal.main_event_loop_pid = os.getpid()
        try:
            async_to_sync(markcoroutinefunction(lambda: View()))()
        except asyncio.CancelledError:
            events.append("cancelled")
        loop.call_soon_threadsafe(finished.set)

    # If it is left waiting, a daemon thread does not keep the tests from ending
    threading.Thread(target=sync_code, daemon=True).start()
    assert sent.wait(5)
    await asyncio.sleep(0)
    (view_task,) = asyncio.all_tasks() - {asyncio.current_task()}
    view_task.cancel()
    await asyncio.wait_for(finished.wait(), 5)
    assert events == ["cancelled"]


@pytest.mark.asyncio
async def test_cancel_reaches_call_made_after_task_cancelled_before_it_starts():
    # Only that task is cancelled at first. The request is cancelled during the
    # next call, which must not be mistaken for the one that has ended.
    sent = watch_sending(asyncio.get_running_loop())
    next_call_started = asyncio.Event()
    events = []

    async def view():
        events.append("view started")

    async def next_call():
        next_call_started.set()
        await asyncio.Event().wait()

    def sync_code():
        for call in (view, next_call):
            try:
                async_to_sync(call)()
            except asyncio.CancelledError:
                events.append(f"{call.__name__} cancelled")

    request = asyncio.create_task(sync_to_async(sync_code, thread_sensitive=False)())
    await asyncio.sleep(0)
    assert sent.wait(5)
    await asyncio.sleep(0)
    (view_task,) = asyncio.all_tasks() - {asyncio.current_task(), request}
    view_task.cancel()
    await asyncio.wait_for(next_call_started.wait(), 5)
    request.cancel()
    done, _ = await asyncio.wait({request}, timeout=5)
    assert done
    assert events == ["view cancelled", "next_call cancelled"]


@pytest.mark.asyncio
async def test_cancel_just_after_first_call_reaches_the_next():
    # The first call has ended when the request handles its cancellation, but
    # the loop has yet to run the callbacks of its task. They must not take the
    # cancellation, which is for the next call.
    request_ended = threading.Event()
    finished = asyncio.Event()
    loop = asyncio.get_running_loop()
    events = []
    run_until_future = CurrentThreadExecutor.run_until_future

    def slow_run_until_future(executor, future, on_idle=None):
        run_until_future(executor, future, on_idle)
        # The thread still uses the future when the callbacks run
        assert request_ended.wait(5)

    async def first_call():
        await asyncio.sleep(0)
        request.cancel()
        return "first call finished"

    async def next_call():
        events.append("next call started")

    def sync_code():
        events.append(async_to_sync(first_call)())
        try:
            async_to_sync(next_call)()
        except asyncio.CancelledError:
            events.append("next call cancelled")
        loop.call_soon_threadsafe(finished.set)

    with mock.patch.object(CurrentThreadExecutor, "run_until_future", slow_run_until_future):
        request = asyncio.create_task(sync_to_async(sync_code, thread_sensitive=False)())
        with pytest.raises(asyncio.CancelledError):
            await request
        request_ended.set()
        await asyncio.wait_for(finished.wait(), 5)
    assert events == ["first call finished", "next call cancelled"]


@pytest.mark.asyncio
@pytest.mark.skipif(
    not getattr(sys, "_is_gil_enabled", lambda: True)(),
    reason="On a free-threaded build, an object may outlive its last reference in another thread",
)
async def test_event_loop_does_not_keep_returned_object():
    # It must be freed in the thread that called async_to_sync, as its
    # destructor may need that thread, or call async_to_sync itself
    loop_blocked = threading.Event()
    checked = threading.Event()

    class Returned:
        pass

    async def view():
        # Block the loop as soon as this has returned
        loop = asyncio.get_running_loop()
        loop.call_soon(lambda: (loop_blocked.set(), checked.wait(5)))
        return Returned()

    def sync_code():
        returned = async_to_sync(view)()
        assert loop_blocked.wait(5)
        is_alive = weakref.ref(returned)
        del returned
        still_alive = is_alive() is not None
        checked.set()
        return still_alive

    assert not await sync_to_async(sync_code, thread_sensitive=False)()
