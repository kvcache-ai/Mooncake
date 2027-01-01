#include <async_simple/executors/SimpleExecutor.h>

int main() {
    // On hosts with libaio headers this constructor and destructor previously
    // pulled in unresolved libaio symbols, even without submitting any I/O.
    async_simple::executors::SimpleExecutor executor(1);
}
