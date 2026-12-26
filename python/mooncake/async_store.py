import asyncio
import functools
from concurrent.futures import Future

from mooncake.store import MooncakeDistributedStore


class MooncakeDistributedStoreAsync(MooncakeDistributedStore):
    def __getattr__(self, name: str):
        if not name.startswith("async_"):
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}'"
            )

        sync_method_name = name[6:]

        if not hasattr(self, sync_method_name):
            raise AttributeError(
                f"'{type(self).__name__}' object has no attribute '{name}' "
                f"(nor '{sync_method_name}')"
            )

        sync_method = getattr(self, sync_method_name)

        if not callable(sync_method):
            raise AttributeError(f"'{sync_method_name}' is not callable")

        async_method = self._make_async_wrapper(sync_method_name, sync_method)
        setattr(self, name, async_method)
        return async_method

    def _make_async_wrapper(self, name, sync_method):
        method = name.removeprefix("batch_")
        borrows_buffer = method.startswith(
            ("get_into", "put_from", "upsert_from")
        ) or method in {
            "get_tensor_into",
            "get_tensor_into_cuda",
            "get_tensor_with_tp_into",
            "piece_put",
            "put_tensor_from",
            "put_tensor_with_tp_from",
            "upsert_tensor_from",
        }

        @functools.wraps(sync_method)
        async def wrapper(*args, **kwargs):
            loop = asyncio.get_running_loop()

            func = functools.partial(sync_method, *args, **kwargs)
            # Store-RS also accepts a registered destination on get_tensor.
            if not borrows_buffer and not (
                name == "get_tensor" and kwargs.get("tensor") is not None
            ):
                return await loop.run_in_executor(None, func)

            # Atomically decide whether cancellation or the worker owns the
            # buffer. Cancelling an asyncio Future cannot stop a running thread.
            gate = Future()

            def invoke():
                if gate.set_running_or_notify_cancel():
                    return func()

            worker = loop.run_in_executor(None, invoke)
            try:
                return await asyncio.shield(worker)
            except asyncio.CancelledError as cancelled:
                if gate.cancel():
                    raise
                # Repeated cancellation must not release a borrowed buffer.
                while not worker.done():
                    try:
                        await asyncio.wait({worker})
                    except asyncio.CancelledError:
                        continue
                if not worker.cancelled():
                    raise cancelled from worker.exception()
                raise

        return wrapper
