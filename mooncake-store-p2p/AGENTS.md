# AGENTS.md

These rules apply to all P2P Store code, including public C++ APIs.

## Error Handling and Logging

- **Do not throw or rethrow in P2P business code.** Catch all dependency exceptions at the call site, log
  the cause, roll back partial work, and return an existing `ErrorCode`.
  Outer layers handle and report failures using error codes only. Preserve
  Python exception behavior in bindings. Third-party code, test frameworks,
  and deliberate fault injection may use exceptions.
- **Log every error return.** Include propagated errors. State the operation,
  error code, and cause of failure. Include relevant identifiers as needed.
  Use `VLOG(1)` for routine cache misses, `WARNING` when a route points to a
  peer missing the object, and `ERROR` for unexpected failures. Use `INFO` for
  significant operational events as needed.
  Keep the event's severity on retries. Rate-limit frequent logs and group
  batch failures by error code as needed. Higher `VLOG` levels add detail.
  Document the reason for any other exception to this rule.
- **Avoid `FATAL` and `CHECK` in business code.** Use them only when safe
  recovery is impossible and continuing risks data corruption or serious
  consistency violations.

## Concurrency and Buffer Lifetimes

- **Identify protected state.** For each lock you define, mark the state it
  protects with `GUARDED_BY(lock_name_)` or an equivalent annotation.
- **Check buffer lifetimes.** Reuse or free a buffer only when no in-flight
  operation can access it again. Apply this rule on every exit path, including
  timeouts and cancellation.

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
