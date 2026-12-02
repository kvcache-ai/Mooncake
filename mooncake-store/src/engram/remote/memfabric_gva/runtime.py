"""One MemFabric SHM runtime per process; separate objects use distinct IDs."""

import threading

_lock = threading.RLock()
_identity = None
_references = 0
_ids = set()


def acquire(url, world, rank, device, shm_id, start_store, timeout):
    global _identity, _references
    import memfabric_hybrid as mf
    from memfabric_hybrid import shm

    identity = (url, world, rank, device)
    with _lock:
        if _identity is not None and _identity != identity:
            raise RuntimeError(
                "MemFabric SHM runtime already uses another group/device"
            )
        if shm_id in _ids:
            raise RuntimeError(f"MemFabric SHM object {shm_id} is already in use")
        if _references == 0:
            if mf.initialize() != 0:
                raise RuntimeError("MemFabric initialization failed")
            try:
                config = shm.ShmConfig()
                config.start_store = start_store
                config.init_timeout = max(1, int(timeout))
                config.create_timeout = max(1, int(timeout))
                config.operation_timeout = max(1, int(timeout))
                if shm.initialize(url, world, rank, device, config) != 0:
                    raise RuntimeError("MemFabric SHM initialization failed")
            except BaseException:
                mf.uninitialize()
                raise
            _identity = identity
        _references += 1
        _ids.add(shm_id)
    return shm


def release(shm_id):
    global _identity, _references
    import memfabric_hybrid as mf
    from memfabric_hybrid import shm

    with _lock:
        if shm_id not in _ids:
            return
        _ids.remove(shm_id)
        _references -= 1
        if _references == 0:
            shm.uninitialize()
            mf.uninitialize()
            _identity = None
