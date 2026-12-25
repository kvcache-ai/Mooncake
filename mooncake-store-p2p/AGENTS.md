# AGENTS.md

These rules apply to all P2P Store code, including public C++ APIs.

## Error Handling and Logging

- **Do not throw or rethrow in P2P business code.** Catch all dependency exceptions at the call site, log
  the cause, roll back partial work, and return an existing `ErrorCode`.
  Outer layers handle and report failures using error codes only. Preserve
  Python exception behavior in bindings. Third-party code, test frameworks,
  and deliberate fault injection may use exceptions.
- **Log every error return.** Include propagated errors. State the operation,
  error code, and cause of failure. Include relevant object identifiers when
  available. Rate-limit frequent errors as needed. Document the reason for
  any other exception to this rule.
- **Choose internal return types by outcome.** Return `ErrorCode` for status
  alone and `tl::expected<T, ErrorCode>` for operations that return data and
  can fail. Use `bool` for predicates and `std::optional<T>` for normal absence.
  If both absence and failure are possible, use
  `tl::expected<std::optional<T>, ErrorCode>`. Preserve public contracts.

## Concurrency and Buffer Lifetimes

- **Identify protected state.** For each lock you define, mark the state it
  protects with `GUARDED_BY(lock_name_)` or an equivalent annotation.
- **Check buffer lifetimes.** Reuse or free a buffer only when no in-flight
  operation can access it again. Apply this rule on every exit path, including
  timeouts and cancellation.
- **Manage resources explicitly.** Keep construction and destruction simple.
  Move complex setup, allocation, and cleanup into lifecycle methods as needed.
  Roll back failed `init` calls so callers can retry. Make `stop`, `wait`, and
  `destroy` idempotent. `stop` rejects new work and signals shutdown without
  blocking. `wait` drains in-flight work and joins workers. Keep dependencies
  alive until callbacks finish and leases are released, even after a timeout.
  Only then may `destroy` release resources. Callers manage normal shutdown
  explicitly. Destructors may call these methods as a fallback and must never
  let exceptions escape. Add only the methods the resource needs.

## Naming and Formatting

- **Files and variables.** Use `snake_case` for filenames, parameters, local
  variables, and public struct fields.
- **Types and functions.** Use `PascalCase` for classes, structs, enum types,
  and free functions. Use `snake_case` for public methods, including RPC
  handlers.
- **Member names.** Use `snake_case_` for class data members, private and
  protected struct fields, and private and protected methods, such as
  `build_heartbeat_request_()`.
- **Constants and namespaces.** Use `UPPER_SNAKE_CASE` for constants,
  enumerators, and macros. Use lowercase for namespaces.
- **Python bindings.** Keep Python binding names unchanged.
- **Formatting.** Use clang-format 20 with the root `.clang-format` (4 spaces,
  80 columns, no automatic include sorting).
