"""One MemFabric BM runtime per process; separate objects use distinct IDs."""

import threading

_lock = threading.RLock()
_identity = None
_references = 0
_ids = set()


def acquire(url, world, rank, device, bm_id, start_store, timeout):
    global _identity, _references
    import memfabric_hybrid as mf
    from memfabric_hybrid import bm

    identity = (url, world, rank, device)
    with _lock:
        if _identity is not None and _identity != identity:
            raise RuntimeError("MemFabric BM runtime already uses another group/device")
        if bm_id in _ids:
            raise RuntimeError(f"MemFabric BM object {bm_id} is already in use")
        if _references == 0:
            if mf.initialize() != 0:
                raise RuntimeError("MemFabric initialization failed")
            try:
                config = bm.BmConfig()
                config.start_store = start_store
                config.init_timeout = max(1, int(timeout))
                config.create_timeout = max(1, int(timeout))
                config.operation_timeout = max(1, int(timeout))
                config.auto_ranking = False
                config.rank_id = rank
                if bm.initialize(url, world, device, config) != 0:
                    raise RuntimeError("MemFabric BM initialization failed")
                if bm.bm_rank_id() != rank:
                    bm.uninitialize()
                    raise RuntimeError("MemFabric BM assigned an unexpected rank")
            except BaseException:
                mf.uninitialize()
                raise
            _identity = identity
        _references += 1
        _ids.add(bm_id)
    return bm


def release(bm_id):
    global _identity, _references
    import memfabric_hybrid as mf
    from memfabric_hybrid import bm

    with _lock:
        if bm_id not in _ids:
            return
        _ids.remove(bm_id)
        _references -= 1
        if _references == 0:
            bm.uninitialize()
            mf.uninitialize()
            _identity = None
