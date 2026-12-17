#ifndef MOONCAKE_PG_INTERNAL_H
#define MOONCAKE_PG_INTERNAL_H

#include <exception>
#include <memory>
#include <new>
#include <type_traits>

#include "error_types.h"
#include "mooncake_communicator.h"
#include "mooncake_pg.h"

struct mooncakePgContext {
    std::unique_ptr<mooncake::MooncakePGContext> impl;
};

namespace mooncake::pg_internal {

mooncakePgResult_t setLastError(mooncakePgResult_t result,
                                const char* message) noexcept;
mooncakePgResult_t setLastError(const PGError& error);

template <typename Function>
mooncakePgResult_t asCApiResult(Function&& function) {
    static_assert(
        std::is_same_v<std::invoke_result_t<Function>, PGResult<void>>);
    try {
        const auto result = function();
        return result.has_value() ? mooncakePgSuccess
                                  : setLastError(result.error());
    } catch (const PGAssertionException& error) {
        return setLastError(mooncakePgInternalError, error.what());
    } catch (const std::bad_alloc& error) {
        return setLastError(mooncakePgSystemError, error.what());
    } catch (const std::exception& error) {
        return setLastError(mooncakePgInternalError, error.what());
    } catch (...) {
        return setLastError(mooncakePgInternalError,
                            "unknown Mooncake PG error");
    }
}

}  // namespace mooncake::pg_internal

#endif  // MOONCAKE_PG_INTERNAL_H
