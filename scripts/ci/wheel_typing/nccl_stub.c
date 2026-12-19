#ifndef NCCL_VERSION
#define NCCL_VERSION 23007
#endif

int ncclGetVersion(int* version) {
    *version = NCCL_VERSION;
    return 0;
}
const char* ncclGetErrorString(int result) {
    (void)result;
    return "test error";
}
#define STUB(name) \
    int name(void) { return 0; }
STUB(ncclGetUniqueId)
STUB(ncclCommInitRankConfig)
STUB(ncclCommWindowRegister)
STUB(ncclCommWindowDeregister)
STUB(ncclCommDestroy)
STUB(ncclPutSignal)
#ifndef MISSING_SIGNAL
STUB(ncclSignal)
#endif
