import asyncio
import asyncio.coroutines
import contextlib
import contextvars
import functools
import inspect
import os
import sys
import threading
import types
import warnings
import weakref
from concurrent.futures import Executor, Future, InvalidStateError, ThreadPoolExecutor
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Coroutine,
    Dict,
    Generic,
    List,
    Optional,
    ParamSpec,
    TypeVar,
    Union,
    overload,
)

from .current_thread_executor import CurrentThreadExecutor
from .local import _CVAR_NAME, Local, _rehome, _thread_critical_cvar_name

if TYPE_CHECKING:
    # This is not available to import at runtime
    from _typeshed import OptExcInfo

_F = TypeVar("_F", bound=Callable[..., Any])
_P = ParamSpec("_P")
_R = TypeVar("_R")

# Callables whose coroutine-ness is fully determined by the object itself.
# For these, the extra `__call__` check in sync_to_async's validation (which
# only matters for class instances with an `async def __call__`) is redundant,
# so it can be skipped. This avoids a second, costly inspect.iscoroutinefunction
# call on the hot `await sync_to_async(self.method)(...)` path.
_DIRECTLY_INTROSPECTABLE_CALLABLES = (
    types.FunctionType,
    types.MethodType,
    types.BuiltinFunctionType,
    types.BuiltinMethodType,
    functools.partial,
)


def get_current_task() -> "Optional[asyncio.Task[Any]]":
    """
    Return the current asyncio task, also from sync code that a task called.

    In sync code, this is the task that called the innermost running
    SyncToAsync function, or None outside such a call. In an event loop, it is
    the same as asyncio.current_task(), so None in a callback.
    """
    try:
        return asyncio.current_task()
    except RuntimeError:
        # No event loop is running in this thread
        return getattr(SyncToAsync.threadlocal, "current_task", None)


def _restore_context(context: contextvars.Context, finished_thread: Optional[int] = None) -> None:
    # Thread-critical Local data is carried through other threads' contexts, so
    # that it is there when a call comes back to its own thread. Nothing can
    # read it once that thread is finished, so drop it then rather than leave
    # it behind in the current context (django/asgiref#610).
    finished_name = None if finished_thread is None else _thread_critical_cvar_name(finished_thread)

    # Check for changes in contextvars, and set them to the current
    # context for downstream consumers
    for cvar in context:
        if cvar.name == finished_name:
            continue
        cvalue = context.get(cvar)
        # asgiref is deliberately moving this context onto the current thread,
        # so re-home any Local storage to it. This keeps Local data visible
        # across async_to_sync / sync_to_async boundaries while leaving data
        # merely inherited by an unrelated thread isolated (see asgiref.local).
        # The type check guards against a foreign cvar that happens to share
        # the name.
        if cvar.name == _CVAR_NAME and type(cvalue) is tuple:
            cvalue = _rehome(cvalue, cvar.get(None))
        try:
            # Compare by identity: an equal value may still be a different
            # object, and __eq__ is arbitrary code (django/asgiref#577).
            if cvar.get() is not cvalue:
                cvar.set(cvalue)
        except LookupError:
            cvar.set(cvalue)


# Python 3.12 deprecates asyncio.iscoroutinefunction() as an alias for
# inspect.iscoroutinefunction(), whilst also removing the _is_coroutine marker.
# The latter is replaced with the inspect.markcoroutinefunction decorator.
# Until 3.12 is the minimum supported Python version, provide a shim.

if hasattr(inspect, "markcoroutinefunction"):
    iscoroutinefunction = inspect.iscoroutinefunction
    markcoroutinefunction: Callable[[_F], _F] = inspect.markcoroutinefunction
else:
    iscoroutinefunction = asyncio.iscoroutinefunction  # type: ignore[assignment]

    def markcoroutinefunction(func: _F) -> _F:
        func._is_coroutine = asyncio.coroutines._is_coroutine  # type: ignore
        return func


class AsyncSingleThreadContext:
    """Context manager to run async code inside the same thread.

    Normally, AsyncToSync functions run either inside a separate ThreadPoolExecutor or
    the main event loop if it exists. This context manager ensures that all AsyncToSync
    functions execute within the same thread.

    This context manager is re-entrant, so only the outer-most call to
    AsyncSingleThreadContext will set the context.

    Usage:

    >>> import asyncio
    >>> with AsyncSingleThreadContext():
    ...     async_to_sync(asyncio.sleep(1))()
    """

    def __init__(self):
        self.token = None

    def __enter__(self):
        try:
            AsyncToSync.async_single_thread_context.get()
        except LookupError:
            self.token = AsyncToSync.async_single_thread_context.set(self)

        return self

    def __exit__(self, exc, value, tb):
        if not self.token:
            return

        executor = AsyncToSync.context_to_thread_executor.pop(self, None)
        if executor:
            executor.shutdown()

        AsyncToSync.async_single_thread_context.reset(self.token)


class ThreadSensitiveContext:
    """Async context manager to manage context for thread sensitive mode

    This context manager controls which thread pool executor is used when in
    thread sensitive mode. By default, a single thread pool executor is shared
    within a process.

    The ThreadSensitiveContext() context manager may be used to specify a
    thread pool per context.

    By default, only the outer-most ThreadSensitiveContext sets the context, and
    the ones inside it do nothing.

    Pass an executor to run the block's thread-sensitive code there instead,
    even inside another context or an AsyncToSync call. The outer context
    applies again after the block. The executor must run one call at a time, all
    on the same thread, like ThreadPoolExecutor(max_workers=1).

    The executor is yours to shut down, and can be used for another block after
    this one. A cancelled call may still be running in it after the block, so
    use shutdown(wait=False) in async code, not a "with" statement: waiting for
    the call would block the event loop, and deadlock if the call needs it.

    A context with an executor can be entered only once. Tasks started inside
    the block must end before it does: thread-sensitive calls that they make
    later raise RuntimeError.

    Usage:

    >>> import time
    >>> async with ThreadSensitiveContext():
    ...     await sync_to_async(time.sleep, 1)()
    """

    def __init__(self, *, executor: Optional[Executor] = None) -> None:
        self._executor = executor
        self.token: "Optional[contextvars.Token[ThreadSensitiveContext]]" = None
        self._old_executor: Optional[CurrentThreadExecutor] = None
        # Only set for a context with an executor
        self._exited = False

    async def __aenter__(self):
        if self._executor is not None:
            if self.token is not None:
                raise RuntimeError("ThreadSensitiveContext is already entered")
            if self._exited:
                # Tasks left over from the first block would run in this one
                raise RuntimeError("ThreadSensitiveContext with an executor cannot be entered again")
            self.token = SyncToAsync.thread_sensitive_context.set(self)
            SyncToAsync.context_to_thread_executor[self] = self._executor
            # SyncToAsync prefers the thread of an outer AsyncToSync call to
            # this context, so hide it for the block. An AsyncToSync call made
            # inside the block still sets its own, and must: the executor's
            # only thread is then waiting for that call, so running anything
            # there would deadlock.
            self._old_executor = getattr(AsyncToSync.executors, "current", None)
            AsyncToSync.executors.current = None
        else:
            try:
                SyncToAsync.thread_sensitive_context.get()
            except LookupError:
                self.token = SyncToAsync.thread_sensitive_context.set(self)

        return self

    async def __aexit__(self, exc, value, tb):
        if not self.token:
            return

        executor = SyncToAsync.context_to_thread_executor.pop(self, None)
        # Set this first: reset() raises in a task other than the one that
        # entered, and later calls must not get a new thread then either
        self._exited = self._executor is not None
        SyncToAsync.thread_sensitive_context.reset(self.token)
        self.token = None
        if self._executor is not None:
            AsyncToSync.executors.current = self._old_executor
            self._old_executor = None
            # The executor is the caller's to shut down
            return
        if executor:
            # Wait for the executor's calls to end, but not with a blocking
            # shutdown(): its thread may itself be waiting for this event loop,
            # which would deadlock (django/asgiref#535). It runs one call at a
            # time, in order, so once this last one is done, they all are.
            try:
                done = executor.submit(lambda: None)
            except RuntimeError:
                # The program is exiting, and waits for the thread itself
                return
            executor.shutdown(wait=False)
            await asyncio.wrap_future(done)


class _TaskContext:
    """
    The async tasks started by the function of one SyncToAsync call, so that
    cancelling the call reaches them.

    A cancellation that no task has received yet is kept for the next one:
    the function may be running sync code, which cannot be interrupted.

    Once a cancellation has ended a task, the function is cleaning up after
    it, and further ones leave its tasks alone. Some callers, such as anyio's
    cancel scopes, repeat a cancellation until the call ends.

    Tasks may be in another thread's event loop (see force_new_loop), hence
    the lock.
    """

    __slots__ = ("_lock", "_tasks", "_task_cancelled", "_cleaning_up", "cancel_pending")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tasks: "List[asyncio.Task[Any]]" = []
        self._task_cancelled = False
        self._cleaning_up = False
        self.cancel_pending = False

    def add(self, task: "asyncio.Task[Any]") -> bool:
        """
        Add a task that is starting. Returns whether a cancellation was
        pending, which is then the task's to act on.
        """
        with self._lock:
            self._tasks.append(task)
            self._task_cancelled, self.cancel_pending = self.cancel_pending, False
            return self._task_cancelled

    def remove(self, task: "asyncio.Task[Any]", exception: Optional[BaseException]) -> None:
        """
        Remove a task that is ending, with the exception it raised, if any.
        """
        with self._lock:
            self._tasks.remove(task)
            if self._task_cancelled and isinstance(exception, asyncio.CancelledError):
                self._cleaning_up = True
                self.cancel_pending = False

    def cancel(self) -> bool:
        """
        Cancel the running task, or the next one if there is none. Returns
        whether to wait for the function, as it has a task that may handle
        the cancellation.
        """
        with self._lock:
            if self._cleaning_up:
                return False
            self.cancel_pending = True
            if not self._tasks:
                return False
            loop = self._tasks[0].get_loop()
            if loop is not asyncio.get_running_loop():
                # The loop cannot close before the task is removed, which
                # takes the lock.
                loop.call_soon_threadsafe(self._cancel_running_task)
                return True
        self._cancel_running_task()
        return True

    def _cancel_running_task(self) -> None:
        with self._lock:
            if not self._tasks:
                # The task ended first, so this is left for the next one.
                return
            self._task_cancelled, self.cancel_pending = True, False
            task = self._tasks[0]
        task.cancel()


def _cancel_result(result: "Future[Any]") -> None:
    try:
        result.set_exception(asyncio.CancelledError())
    except InvalidStateError:
        # It has arrived
        pass


class _LoopWatcher:
    """
    Watches the event loop that a thread is waiting for a result from.

    A loop may end before the coroutine it was sent does, and the result then
    never arrives. The thread must not wait for it forever: that would keep the
    program from exiting, and block other code that needs the thread, such as
    all thread-sensitive code if it is the shared one. Nothing tells when a loop
    ends, so the thread calls check() every now and then while it waits.
    """

    __slots__ = ("_loop", "_result", "_awaiting_run")

    def __init__(self, loop: asyncio.AbstractEventLoop, result: "Future[Any]") -> None:
        self._loop = loop
        self._result = result
        self._awaiting_run = False

    def check(self) -> None:
        """
        Cancel the result if the loop has ended.
        """
        if not self._loop.is_closed():
            # A loop that has stopped may be run again until it is closed
            if self._loop.is_running() or not self._program_is_exiting():
                return
            if not self._awaiting_run:
                # Wait for that until the next check, but no longer. The loop
                # may run in short steps, all between two checks, so have it
                # tell. It raises RuntimeError if it has just closed.
                self._awaiting_run = True
                with contextlib.suppress(RuntimeError):
                    self._loop.call_soon_threadsafe(self._has_run)
                return
        _cancel_result(self._result)

    def _has_run(self) -> None:
        self._awaiting_run = False

    @staticmethod
    def _program_is_exiting() -> bool:
        # Python sets this before it waits for all threads to end. Public
        # alternatives, such as atexit, only come after that.
        return getattr(threading, "_SHUTTING_DOWN", False)


class AsyncToSync(Generic[_P, _R]):
    """
    Utility class which turns an awaitable that only works on the thread with
    the event loop into a synchronous callable that works in a subthread.

    If the call stack contains an async loop, the code runs there.
    Otherwise, the code runs in a new loop in a new thread.

    Either way, this thread then pauses and waits to run any thread_sensitive
    code called from further down the call stack using SyncToAsync, before
    finally exiting once the async task returns.
    """

    # Keeps a reference to the CurrentThreadExecutor in local context, so that
    # any sync_to_async inside the wrapped code can find it.
    executors: "Local" = Local()

    # When we can't find a CurrentThreadExecutor from the context, such as
    # inside create_task, we'll look it up here from the running event loop.
    loop_thread_executors: "Dict[asyncio.AbstractEventLoop, CurrentThreadExecutor]" = {}

    async_single_thread_context: "contextvars.ContextVar[AsyncSingleThreadContext]" = contextvars.ContextVar(
        "async_single_thread_context"
    )

    context_to_thread_executor: "weakref.WeakKeyDictionary[AsyncSingleThreadContext, ThreadPoolExecutor]" = (
        weakref.WeakKeyDictionary()
    )

    def __init__(
        self,
        awaitable: Union[
            Callable[_P, Coroutine[Any, Any, _R]],
            Callable[_P, Awaitable[_R]],
        ],
        force_new_loop: bool = False,
    ):
        if not callable(awaitable) or (
            not iscoroutinefunction(awaitable) and not iscoroutinefunction(getattr(awaitable, "__call__", awaitable))
        ):
            # Python does not have very reliable detection of async functions
            # (lots of false negatives) so this is just a warning.
            warnings.warn("async_to_sync was passed a non-async-marked callable", stacklevel=2)
        self.awaitable = awaitable
        try:
            self.__self__ = self.awaitable.__self__  # ty: ignore[unresolved-attribute]
        except AttributeError:
            pass
        self.force_new_loop = force_new_loop

    def __call__(self, *args: _P.args, **kwargs: _P.kwargs) -> _R:
        __traceback_hide__ = True  # noqa: F841

        # The loop is resolved at call time, not at construction: a wrapper may
        # outlive the loop that was running when it was built
        # (django/asgiref#562). If we're
        # inside a SyncToAsync worker thread, its threadlocal points back to the
        # parent event loop.
        main_event_loop = None
        if not self.force_new_loop:
            main_event_loop_pid = getattr(SyncToAsync.threadlocal, "main_event_loop_pid", None)
            # We make sure the parent loop is from the same process - if
            # they've forked, this is not going to be valid any more
            # (django/asgiref#194)
            if main_event_loop_pid and main_event_loop_pid == os.getpid():
                main_event_loop = getattr(SyncToAsync.threadlocal, "main_event_loop", None)

        # You can't call AsyncToSync from a thread with a running event loop
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError(
                "You cannot use AsyncToSync in the same thread as an async event loop - "
                "just await the async function directly."
            )

        # Make a future for the return information
        call_result: "Future[_R]" = Future()

        # Make a CurrentThreadExecutor we'll use to idle in this thread - we
        # need one for every sync frame, even if there's one above us in the
        # same thread.
        old_executor = getattr(self.executors, "current", None)
        current_executor = CurrentThreadExecutor(old_executor)
        self.executors.current = current_executor

        # Wrapping context in list so it can be reassigned from within
        # `main_wrap`.
        context = [contextvars.copy_context()]

        # Get task context so that parent task knows which task to propagate
        # an asyncio.CancelledError to.
        task_context = SyncToAsync._get_task_context()

        # The thread a new event loop runs in, if one is made, and whether
        # that thread is used for this call only.
        loop_thread: Optional[int] = None
        loop_thread_is_single_use = False

        # Use call_soon_threadsafe to schedule a synchronous callback on the
        # main event loop's thread if it's there, otherwise make a new loop
        # in this thread.
        try:
            # prepare an awaitable which can be passed as is to self.main_wrap,
            # so that `args` and `kwargs` don't need to be
            # destructured when passed to self.main_wrap
            # (which is required by `ParamSpec`)
            # as that may cause overlapping arguments
            inner = self.awaitable(*args, **kwargs)
            awaitable = self.main_wrap(call_result, sys.exc_info(), task_context, context, inner)

            def run_new_loop() -> None:
                nonlocal loop_thread
                loop_thread = threading.get_ident()

                async def new_loop_wrap() -> None:
                    loop = asyncio.get_running_loop()
                    self.loop_thread_executors[loop] = current_executor
                    try:
                        await awaitable
                    finally:
                        del self.loop_thread_executors[loop]

                asyncio.run(new_loop_wrap())

            # Used in the event loop's thread, which must not keep the returned
            # object alive: freeing it may run code that needs this thread
            result_ref = weakref.ref(call_result)

            def start_task(loop: asyncio.AbstractEventLoop) -> None:
                loop.create_task(awaitable).add_done_callback(task_done)

            def task_done(task: "asyncio.Task[None]") -> None:
                result = result_ref()
                if result is None or result.done():
                    return
                # main_wrap always sets the result, so it has not run: the task
                # was cancelled before its first step, as when asyncio.run()
                # ends. Do what main_wrap does for a cancelled task.
                if asyncio.iscoroutine(inner):
                    inner.close()
                if task_context is not None:
                    task_context.add(task)
                    task_context.remove(task, asyncio.CancelledError())
                _cancel_result(result)

            # is_running() guards against a stale threadlocal loop that has
            # since stopped: call_soon_threadsafe on it would succeed but the
            # callback would never run, parking this thread forever
            # (django/asgiref#525).
            if main_event_loop is not None and main_event_loop.is_running():
                try:
                    main_event_loop.call_soon_threadsafe(start_task, main_event_loop)
                except RuntimeError:
                    running_in_main_event_loop = False
                else:
                    running_in_main_event_loop = True
                    # Run the CurrentThreadExecutor until the future is done.
                    watcher = _LoopWatcher(main_event_loop, call_result)
                    current_executor.run_until_future(call_result, on_idle=watcher.check)
            else:
                running_in_main_event_loop = False

            if not running_in_main_event_loop:
                loop_executor = None

                if self.async_single_thread_context.get(None):
                    single_thread_context = self.async_single_thread_context.get()

                    if single_thread_context in self.context_to_thread_executor:
                        loop_executor = self.context_to_thread_executor[single_thread_context]
                    else:
                        loop_executor = ThreadPoolExecutor(max_workers=1)
                        self.context_to_thread_executor[single_thread_context] = loop_executor
                else:
                    # Make our own event loop - in a new thread - and run inside that.
                    loop_executor = ThreadPoolExecutor(max_workers=1)
                    loop_thread_is_single_use = True

                loop_future = loop_executor.submit(run_new_loop)
                # Run the CurrentThreadExecutor until the future is done.
                current_executor.run_until_future(loop_future)
                # Wait for future and/or allow for exception propagation
                loop_future.result()
        finally:
            _restore_context(context[0], finished_thread=loop_thread if loop_thread_is_single_use else None)
            # Restore old current thread executor state
            self.executors.current = old_executor

        # Wait for results from the future.
        return call_result.result()

    def __get__(self, parent: Any, objtype: Any) -> Callable[_P, _R]:
        """
        Include self for methods
        """
        func = functools.partial(self.__call__, parent)
        return functools.update_wrapper(func, self.awaitable)

    async def main_wrap(
        self,
        call_result: "Future[_R]",
        exc_info: "OptExcInfo",
        task_context: Optional[_TaskContext],
        context: List[contextvars.Context],
        awaitable: Union[Coroutine[Any, Any, _R], Awaitable[_R]],
    ) -> None:
        """
        Wraps the awaitable with something that puts the result into the
        result/exception future.
        """

        __traceback_hide__ = True  # noqa: F841

        if context is not None:
            _restore_context(context[0])

        current_task = asyncio.current_task()
        cancelled = False
        if current_task is not None and task_context is not None:
            cancelled = task_context.add(current_task)

        exception: Optional[BaseException] = None
        try:
            if cancelled:
                # Don't run any of the coroutine, as when asyncio cancels a
                # task before its first step. task.cancel() would only take
                # effect where it suspends, which it may never do.
                if asyncio.iscoroutine(awaitable):
                    awaitable.close()
                raise asyncio.CancelledError()
            # If we have an exception, run the function inside the except block
            # after raising it so exc_info is correctly populated.
            if exc_info[1]:
                try:
                    raise exc_info[1]
                except BaseException:
                    result = await awaitable
            else:
                result = await awaitable
        except BaseException as e:
            exception = e

        if current_task is not None and task_context is not None:
            task_context.remove(current_task, exception)

        # The context must be captured strictly before call_result resolves:
        # resolving wakes the sync thread parked in __call__, which reads
        # context[0] immediately - capturing after would race with that read
        # and lose the awaitable's context changes.
        context[0] = contextvars.copy_context()

        try:
            if exception is not None:
                call_result.set_exception(exception)
            else:
                call_result.set_result(result)
        except InvalidStateError:
            # The loop had ended, so the result was cancelled. This task is
            # being thrown away, or the loop was run again.
            pass


class SyncToAsync(Generic[_P, _R]):
    """
    Utility class which turns a synchronous callable into an awaitable that
    runs in a threadpool. It also sets a threadlocal inside the thread so
    calls to AsyncToSync can escape it.

    If thread_sensitive is passed, the code will run in the same thread as any
    outer code. This is needed for underlying Python code that is not
    threadsafe (for example, code which handles SQLite database connections).

    If the outermost program is async (i.e. SyncToAsync is outermost), then
    this will be a dedicated single sub-thread that all sync code runs in,
    one after the other. If the outermost program is sync (i.e. AsyncToSync is
    outermost), this will just be the main thread. This is achieved by idling
    with a CurrentThreadExecutor while AsyncToSync is blocking its sync parent,
    rather than just blocking.

    If executor is passed in, that will be used instead of the loop's default executor.
    In order to pass in an executor, thread_sensitive must be set to False, otherwise
    a TypeError will be raised.

    Cancelling the call cancels the async code the function is waiting for, if
    any, and the call then ends when the function does. If the function is
    running sync code instead, the call ends at once while the function carries
    on in its thread, and its next AsyncToSync call raises CancelledError. Once
    async code has been cancelled, cancelling the call again ends it at once
    and leaves the function to clean up.
    """

    # Storage for main event loop references
    threadlocal = threading.local()

    # Single-thread executor for thread-sensitive code
    single_thread_executor = ThreadPoolExecutor(max_workers=1)

    # Maintain a contextvar for the current execution context. Optionally used
    # for thread sensitive mode.
    thread_sensitive_context: "contextvars.ContextVar[ThreadSensitiveContext]" = contextvars.ContextVar(
        "thread_sensitive_context"
    )

    # Contextvar that is used to detect if the single thread executor
    # would be awaited on while already being used in the same context
    deadlock_context: "contextvars.ContextVar[bool]" = contextvars.ContextVar("deadlock_context")

    # Maintaining a weak reference to the context ensures that thread pools are
    # erased once the context goes out of scope. This terminates the thread pool,
    # unless a caller that passed it to the context still holds it.
    context_to_thread_executor: "weakref.WeakKeyDictionary[ThreadSensitiveContext, Executor]" = (
        weakref.WeakKeyDictionary()
    )

    def __init__(
        self,
        func: Callable[_P, _R],
        thread_sensitive: bool = True,
        executor: Optional["ThreadPoolExecutor"] = None,
        context: Optional[contextvars.Context] = None,
    ) -> None:
        if (
            not callable(func)
            or iscoroutinefunction(func)
            or (
                not isinstance(func, _DIRECTLY_INTROSPECTABLE_CALLABLES)
                and iscoroutinefunction(getattr(func, "__call__", func))
            )
        ):
            raise TypeError("sync_to_async can only be applied to sync functions.")

        functools.update_wrapper(self, func)
        self.func = func
        self.context = context

        self._thread_sensitive = thread_sensitive
        markcoroutinefunction(self)  # ty: ignore[invalid-argument-type]
        if thread_sensitive and executor is not None:
            raise TypeError("executor must not be set when thread_sensitive is True")
        self._executor = executor
        try:
            self.__self__ = func.__self__  # type: ignore
        except AttributeError:
            pass

    async def __call__(self, *args: _P.args, **kwargs: _P.kwargs) -> _R:
        __traceback_hide__ = True  # noqa: F841
        loop = asyncio.get_running_loop()
        calling_task = asyncio.current_task()

        # Work out what thread to run the code in
        if self._thread_sensitive:
            current_thread_executor = getattr(AsyncToSync.executors, "current", None)
            if current_thread_executor:
                # If we have a parent sync thread above somewhere, use that
                executor = current_thread_executor
            elif self.thread_sensitive_context.get(None):
                # If we have a way of retrieving the current context, attempt
                # to use a per-context thread pool executor
                thread_sensitive_context = self.thread_sensitive_context.get()

                if thread_sensitive_context._exited:
                    # This task was started inside a context with an executor,
                    # and has outlived it. A new thread would not be the one
                    # that the context promised.
                    raise RuntimeError(
                        "ThreadSensitiveContext has exited. Tasks created inside a context with an executor "
                        "must finish before it exits."
                    )
                if thread_sensitive_context in self.context_to_thread_executor:
                    # Re-use thread executor in current context
                    executor = self.context_to_thread_executor[thread_sensitive_context]
                else:
                    # Create new thread executor in current context
                    executor = ThreadPoolExecutor(max_workers=1)
                    self.context_to_thread_executor[thread_sensitive_context] = executor
            elif loop in AsyncToSync.loop_thread_executors:
                # Re-use thread executor for running loop
                executor = AsyncToSync.loop_thread_executors[loop]
            elif self.deadlock_context.get(False):
                raise RuntimeError("Single thread executor already being used, would deadlock")
            else:
                # Otherwise, we run it in a fixed single thread
                executor = self.single_thread_executor
                self.deadlock_context.set(True)
        else:
            # Use the passed in executor, or the loop's default if it is None
            executor = self._executor

        context = contextvars.copy_context() if self.context is None else self.context
        # ``child`` is the deferred sync function to be run, with its args
        # and kwargs bound.
        child = functools.partial(self.func, *args, **kwargs)

        # On the worker thread, thread_handler runs ``func(child)``. ``func``
        # enters ``context`` (via context.run); then, inside it, ``run_child``
        # re-homes any Local storage to the worker thread so it stays visible
        # there (see _restore_context), and finally calls ``child``.
        def func(child: Callable[[], _R]) -> _R:
            def run_child() -> _R:
                # For get_current_task(). This is not a context variable, as a
                # child task would inherit its parent's. Put the old value back
                # afterwards: this may be a nested call, and an idle thread
                # must not keep the task alive.
                old_task = getattr(self.threadlocal, "current_task", None)
                self.threadlocal.current_task = calling_task
                try:
                    _restore_context(context)
                    return child()
                finally:
                    self.threadlocal.current_task = old_task

            return context.run(run_child)

        task_context = _TaskContext()

        # Run the code in the right thread
        exec_coro = loop.run_in_executor(
            executor,
            functools.partial(
                self.thread_handler,
                loop,
                sys.exc_info(),
                task_context,
                func,
                child,
            ),
        )
        ret: _R
        try:
            try:
                ret = await asyncio.shield(exec_coro)
            except asyncio.CancelledError:
                # Stay in this block, so that what is raised from here on has
                # this error as its context: callers may look for their own
                # message.
                if exec_coro.done():
                    raise
                while task_context.cancel():
                    # The task may handle the cancellation, so wait to see how
                    # the function ends.
                    try:
                        ret = await asyncio.shield(exec_coro)
                        break
                    except asyncio.CancelledError:
                        if exec_coro.done():
                            raise
                else:
                    # The thread is running sync code or cleaning up, which may
                    # take any time, so stop waiting for it.
                    exec_coro.cancel()
                    raise
                if task_context.cancel_pending:
                    # The task ended before it could be cancelled
                    raise
        except GeneratorExit:
            # The event loop ended before this call did, and the garbage
            # collector is closing this coroutine. It does so in the context of
            # any code that happens to be running, so leave that alone.
            raise
        except BaseException:
            self._leave_thread(exec_coro, context)
            raise
        self._leave_thread(exec_coro, context)

        return ret

    def _leave_thread(self, exec_coro: "asyncio.Future[_R]", context: contextvars.Context) -> None:
        """
        Restore the state of the calling task once a call has ended.
        """
        # Only copy the thread's context back once the thread has finished.
        # After a cancellation it may still be running, and its context holds
        # state that is only valid there, such as the CurrentThreadExecutor of
        # an in-progress async_to_sync call (django/asgiref#621).
        thread_finished = exec_coro.done() and not exec_coro.cancelled()
        if self.context is None and thread_finished:
            _restore_context(context)
        self.deadlock_context.set(False)

    def __get__(self, parent: Any, objtype: Any) -> Callable[_P, Coroutine[Any, Any, _R]]:
        """
        Include self for methods
        """
        func = functools.partial(self.__call__, parent)
        return functools.update_wrapper(func, self.func)

    @classmethod
    def _get_task_context(cls) -> Optional[_TaskContext]:
        """
        The task context of the function running in this thread, if any.
        """
        # Like the event loop, it is of no use to a forked process
        if getattr(cls.threadlocal, "main_event_loop_pid", None) != os.getpid():
            return None
        return getattr(cls.threadlocal, "task_context", None)

    def thread_handler(self, loop, exc_info, task_context, func, *args, **kwargs):
        """
        Wraps the sync application with exception handling.
        """

        __traceback_hide__ = True  # noqa: F841

        # This may be a nested call, made by async code that an outer function is
        # waiting for in this thread. Put the outer call's task context back
        # afterwards, so that it can still cancel what the function does next.
        old_task_context = self._get_task_context()

        # Set the threadlocal for AsyncToSync
        self.threadlocal.main_event_loop = loop
        self.threadlocal.main_event_loop_pid = os.getpid()
        self.threadlocal.task_context = task_context

        try:
            # Run the function
            # If we have an exception, run the function inside the except block
            # after raising it so exc_info is correctly populated.
            if exc_info[1]:
                try:
                    raise exc_info[1]
                except BaseException:
                    return func(*args, **kwargs)
            else:
                return func(*args, **kwargs)
        finally:
            self.threadlocal.task_context = old_task_context


@overload
def async_to_sync(
    *,
    force_new_loop: bool = False,
) -> Callable[
    [Union[Callable[_P, Coroutine[Any, Any, _R]], Callable[_P, Awaitable[_R]]]],
    Callable[_P, _R],
]: ...


@overload
def async_to_sync(
    awaitable: Union[
        Callable[_P, Coroutine[Any, Any, _R]],
        Callable[_P, Awaitable[_R]],
    ],
    *,
    force_new_loop: bool = False,
) -> Callable[_P, _R]: ...


def async_to_sync(
    awaitable: Optional[
        Union[
            Callable[_P, Coroutine[Any, Any, _R]],
            Callable[_P, Awaitable[_R]],
        ]
    ] = None,
    *,
    force_new_loop: bool = False,
) -> Union[
    Callable[
        [Union[Callable[_P, Coroutine[Any, Any, _R]], Callable[_P, Awaitable[_R]]]],
        Callable[_P, _R],
    ],
    Callable[_P, _R],
]:
    if awaitable is None:
        return lambda f: AsyncToSync(
            f,
            force_new_loop=force_new_loop,
        )
    return AsyncToSync(
        awaitable,
        force_new_loop=force_new_loop,
    )


@overload
def sync_to_async(
    *,
    thread_sensitive: bool = True,
    executor: Optional["ThreadPoolExecutor"] = None,
    context: Optional[contextvars.Context] = None,
) -> Callable[[Callable[_P, _R]], Callable[_P, Coroutine[Any, Any, _R]]]: ...


@overload
def sync_to_async(
    func: Callable[_P, _R],
    *,
    thread_sensitive: bool = True,
    executor: Optional["ThreadPoolExecutor"] = None,
    context: Optional[contextvars.Context] = None,
) -> Callable[_P, Coroutine[Any, Any, _R]]: ...


def sync_to_async(
    func: Optional[Callable[_P, _R]] = None,
    *,
    thread_sensitive: bool = True,
    executor: Optional["ThreadPoolExecutor"] = None,
    context: Optional[contextvars.Context] = None,
) -> Union[
    Callable[[Callable[_P, _R]], Callable[_P, Coroutine[Any, Any, _R]]],
    Callable[_P, Coroutine[Any, Any, _R]],
]:
    if func is None:
        return lambda f: SyncToAsync(
            f,
            thread_sensitive=thread_sensitive,
            executor=executor,
            context=context,
        )
    return SyncToAsync(
        func,
        thread_sensitive=thread_sensitive,
        executor=executor,
        context=context,
    )
