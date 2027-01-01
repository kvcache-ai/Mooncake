#include <brpc_fast/service.h>

// Pull in the runtime and its dependencies without a Python dependency.
extern "C" void PyInit__store() { brpc_fast::FastServer server; }
