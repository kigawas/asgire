# Changelog

## Unreleased

- Upload a PEP 740 attestation with each file on PyPI, which shows that this repository's release workflow uploaded it. 3.14.1 was meant to have them, but its files went up without one

## 3.14.1

- Drop support for Python 3.10, which has reached its end of life, syncing upstream [asgiref#581](https://github.com/django/asgiref/pull/581). asgire now needs Python 3.11 or later, and no longer depends on `typing_extensions`
- Publish releases with PyPI trusted publishing instead of API tokens

## 3.14.0

- Add support for Python 3.15, including its free-threaded build, syncing upstream [asgiref#581](https://github.com/django/asgiref/pull/581)
- This is the last version that supports Python 3.10, which has reached its end of life. Upstream has already dropped it
- Deprecate `asgiref.timeout.timeout`, which will be removed in a future version: use `asyncio.timeout()` instead, syncing upstream [asgiref#598](https://github.com/django/asgiref/pull/598). Unlike the old class, `asyncio.timeout()` only works with `async with`, not `with`, and its `expired()` is a method, so `if cm.expired:` would always be true. Python 3.10 doesn't have it, so there is no warning there
- Add `ThreadSensitiveContext(executor=...)`, which runs a block's thread-sensitive code in your own single-thread executor, even inside another `ThreadSensitiveContext` or an `async_to_sync` call, syncing upstream [asgiref#596](https://github.com/django/asgiref/pull/596)
- Add `asgiref.sync.get_current_task()`, which returns the current asyncio task, including in sync code called through `sync_to_async`, syncing upstream [asgiref#609](https://github.com/django/asgiref/pull/609)
- `ThreadSensitiveContext` no longer starts an extra thread to shut down its executor when it exits, syncing upstream [asgiref#612](https://github.com/django/asgiref/pull/612). It still waits for the executor's calls to finish, but the executor's thread, and any `threading.local` data in it, may now end shortly after the block does
- Fix context changes being lost or crashing when crossing `sync_to_async` / `async_to_sync`: values are now compared by identity rather than `==`, so an equal but distinct object is propagated and a value's `__eq__` is never called, syncing upstream [asgiref#577](https://github.com/django/asgiref/pull/577)
- Fix a cancelled `sync_to_async` call copying context back from a worker thread that is still running, which could fail later thread-sensitive calls with `CurrentThreadExecutor already quit or is broken`, syncing upstream [asgiref#621](https://github.com/django/asgiref/issues/621)
- Fix `Local(thread_critical=True)` leaking a context variable and its value into the caller on every `async_to_sync` call that runs in its own event loop thread, syncing upstream [asgiref#610](https://github.com/django/asgiref/issues/610). Data set inside an `AsyncSingleThreadContext` is still kept after it exits, as in upstream
- Fix `WsgiToAsgi` crashing when `scope["server"]` is `None`, and reporting `SERVER_PORT` as `"None"` for unix sockets (now `"0"`), syncing upstream [asgiref#553](https://github.com/django/asgiref/pull/553)
- Fix `ApplicationCommunicator` leaving the calling task marked as being cancelled after a handled timeout, by using `asyncio.timeout()` on Python 3.11+, syncing upstream [asgiref#598](https://github.com/django/asgiref/pull/598)
- Setting `_data` on a `Local(thread_critical=True)` in async code now raises `AttributeError` instead of corrupting its storage, syncing upstream [asgiref#576](https://github.com/django/asgiref/pull/576)
- Fix cancelled `sync_to_async` calls leaving async code running forever (in upstream), such as a long-polling view behind sync middleware after the client disconnects. The cancellation was lost if it arrived while sync code was running or just before the view started, after an earlier `async_to_sync` call that itself used `sync_to_async`, or when the view ran with `force_new_loop`, which also raised `RuntimeError: ... attached to a different loop`. Unlike upstream, if sync code is running when the cancellation arrives, the next `async_to_sync` call made by that code now raises `CancelledError` without starting its coroutine, even if it is not the view
- Fix a thread waiting forever if the event loop ends before the coroutine that the thread sent to it through `async_to_sync` (in upstream). This kept the program from exiting, and blocked all later thread-sensitive code, even in another event loop. It could happen whenever `asyncio.run()` ended just after such a call, or a loop was closed, or stopped for good, without cancelling its tasks. The call now raises `CancelledError`: at once if `asyncio.run()` cancels it, and otherwise about a second after the loop has closed, or later if other code keeps sending work to the thread. A loop that has only stopped may be run again, so a call that waits for one is only cancelled once the program is exiting and the loop has stayed stopped for about a second
- Fix a `sync_to_async` call changing the context of unrelated code when it is garbage collected, after its event loop closed before the call had finished (in upstream)

## 3.13.0

- `AsyncToSync` now resolves the event loop at call time instead of capturing it at construction, syncing upstream [asgiref#562](https://github.com/django/asgiref/issues/562). A wrapper built while a loop is running no longer binds to that loop, so it cannot deadlock on it later (e.g. pytest-asyncio stopping the loop between tests); the stopped-loop guard from previous version is kept for the parent-loop (threadlocal) path, which upstream does not guard
- Fix an event loop deadlock when exiting `ThreadSensitiveContext` while its executor thread was still blocked waiting on the event loop, syncing upstream [asgiref#535](https://github.com/django/asgiref/issues/535). The executor is now joined in a dedicated thread rather than blocking the loop (or starving its default executor)
- Fix `StatelessServer.run()` failing on Python 3.14, where `asyncio.get_event_loop()` no longer creates an event loop if none exists; it now uses `asyncio.run()`, syncing upstream [asgiref#559](https://github.com/django/asgiref/issues/559)
- Fix `Local` leaking data between unrelated sync threads when `sys.flags.thread_inherit_context` is enabled (Python 3.14+, default on free-threaded builds): storage is now tagged with its owning thread and re-homed only when asgiref intentionally moves work across threads, syncing upstream [asgiref#564](https://github.com/django/asgiref/pull/564)
- Run CI against the free-threaded builds of Python 3.13 and 3.14
- Speed up `Local` attribute access well beyond the pre-tagging baseline: the thread tag is a plain inline-built tuple instead of a class instance, the per-access lock is gone (contextvar storage is thread-confined, so there is no shared mutable state to guard), and storage access is flattened into `Local`'s own accessors instead of dispatching through an inner object
- Fix a lost-update race in `AsyncToSync` (in upstream): the finished awaitable's context is now captured before the waiting sync thread is released, so context and `Local` changes made by the async code can no longer be lost when the waiter wakes first. Surfaced as a rare flake on free-threaded builds, where the window is genuinely parallel

## 3.12.2

- Speed up `Local` attribute access ~3x by removing per-access context-manager overhead
- Speed up `sync_to_async(func)` construction for functions/methods by skipping a redundant `iscoroutinefunction` check (helps the inline `await sync_to_async(self.method)(...)` pattern)

## 3.12.1

- Remove Python 3.9 related code completely
- Fix WSGI thread contention bug

## 3.12.0

- Drop Python 3.9 support
- Fix stopped loop deadlock: [asgiref#525](https://github.com/django/asgiref/issues/525)
- Initial release
