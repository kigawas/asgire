import asyncio
import asyncio.coroutines
import contextvars
import functools
import inspect
import os
import sys
import threading
import types
import warnings
import weakref
from concurrent.futures import Future, InvalidStateError, ThreadPoolExecutor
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
    Set,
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

    This context manager is re-entrant, so only the outer-most call to
    ThreadSensitiveContext will set the context.

    Usage:

    >>> import time
    >>> async with ThreadSensitiveContext():
    ...     await sync_to_async(time.sleep, 1)()
    """

    def __init__(self):
        self.token = None

    async def __aenter__(self):
        try:
            SyncToAsync.thread_sensitive_context.get()
        except LookupError:
            self.token = SyncToAsync.thread_sensitive_context.set(self)

        return self

    async def __aexit__(self, exc, value, tb):
        if not self.token:
            return

        executor = SyncToAsync.context_to_thread_executor.pop(self, None)
        SyncToAsync.thread_sensitive_context.reset(self.token)
        if executor:
            # The executor's worker thread may itself be waiting for this
            # event loop, so a blocking shutdown() here would deadlock it
            # (django/asgiref#535). Join in a dedicated thread, not the loop's
            # default executor: work queued there may itself be needed to
            # unpark the worker, and joins occupying its slots would starve it.
            future: "Future[None]" = Future()

            def join() -> None:
                executor.shutdown()
                try:
                    future.set_result(None)
                except InvalidStateError:
                    # The await below was cancelled while we were joining.
                    pass

            threading.Thread(target=join, daemon=True).start()
            await asyncio.wrap_future(future)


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


class _LoopResults:
    """
    The results that threads are waiting for from an event loop that
    AsyncToSync runs.

    A coroutine that is sent to a loop just before it ends never starts, and
    its result never arrives. The results still missing once the loop has
    closed are cancelled, so that no thread waits for them forever.
    """

    __slots__ = ("_lock", "_results", "_closed")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._results: "Set[Future[Any]]" = set()
        self._closed = False

    def add(self, result: "Future[Any]") -> None:
        """
        Add the result of a coroutine that has been sent to the loop.
        """
        with self._lock:
            closed = self._closed
            if not closed:
                self._results.add(result)
        if closed:
            self._cancel(result)
        else:
            result.add_done_callback(self._discard)

    def close(self) -> None:
        """
        Cancel the missing results. Call this once the loop has closed.
        """
        with self._lock:
            self._closed = True
            results = list(self._results)
        for result in results:
            self._cancel(result)

    def _discard(self, result: "Future[Any]") -> None:
        with self._lock:
            self._results.discard(result)

    @staticmethod
    def _cancel(result: "Future[Any]") -> None:
        try:
            result.set_exception(asyncio.CancelledError())
        except InvalidStateError:
            # It arrived before the loop closed
            pass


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

    # The results that threads are waiting for from each event loop we run.
    loop_results: "Dict[asyncio.AbstractEventLoop, _LoopResults]" = {}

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
            awaitable = self.main_wrap(
                call_result,
                sys.exc_info(),
                task_context,
                context,
                # prepare an awaitable which can be passed as is to self.main_wrap,
                # so that `args` and `kwargs` don't need to be
                # destructured when passed to self.main_wrap
                # (which is required by `ParamSpec`)
                # as that may cause overlapping arguments
                self.awaitable(*args, **kwargs),
            )

            def run_new_loop() -> None:
                nonlocal loop_thread
                loop_thread = threading.get_ident()
                loop: Optional[asyncio.AbstractEventLoop] = None
                results = _LoopResults()

                async def new_loop_wrap() -> None:
                    nonlocal loop
                    loop = asyncio.get_running_loop()
                    self.loop_thread_executors[loop] = current_executor
                    self.loop_results[loop] = results
                    try:
                        await awaitable
                    finally:
                        del self.loop_thread_executors[loop]

                try:
                    asyncio.run(new_loop_wrap())
                finally:
                    results.close()
                    self.loop_results.pop(loop, None)  # type: ignore[arg-type]

            # is_running() guards against a stale threadlocal loop that has
            # since stopped: call_soon_threadsafe on it would succeed but the
            # callback would never run, parking this thread forever
            # (django/asgiref#525).
            if main_event_loop is not None and main_event_loop.is_running():
                # Look this up first: it is only removed after the loop has
                # closed, and then call_soon_threadsafe raises.
                results = self.loop_results.get(main_event_loop)
                try:
                    main_event_loop.call_soon_threadsafe(main_event_loop.create_task, awaitable)
                except RuntimeError:
                    running_in_main_event_loop = False
                else:
                    running_in_main_event_loop = True
                    if results is not None:
                        results.add(call_result)
                    # Run the CurrentThreadExecutor until the future is done.
                    current_executor.run_until_future(call_result)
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

        if exception is not None:
            call_result.set_exception(exception)
        else:
            call_result.set_result(result)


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
    # erased once the context goes out of scope. This terminates the thread pool.
    context_to_thread_executor: "weakref.WeakKeyDictionary[ThreadSensitiveContext, ThreadPoolExecutor]" = (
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
                _restore_context(context)
                return child()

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
            ret = await asyncio.shield(exec_coro)
        except asyncio.CancelledError:
            # Stay in this block, so that what is raised from here on has this
            # error as its context: callers may look for their own message.
            if exec_coro.done():
                raise
            while task_context.cancel():
                # The task may handle the cancellation, so wait to see how the
                # function ends.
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
        finally:
            # Only copy the thread's context back once the thread has finished.
            # After a cancellation it may still be running, and its context
            # holds state that is only valid there, such as the
            # CurrentThreadExecutor of an in-progress async_to_sync call
            # (django/asgiref#621).
            thread_finished = exec_coro.done() and not exec_coro.cancelled()
            if self.context is None and thread_finished:
                _restore_context(context)
            self.deadlock_context.set(False)

        return ret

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
