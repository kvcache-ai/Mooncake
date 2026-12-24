# AGENTS.md

These rules apply to all P2P Store code, including public C++ APIs.

## Error Handling and Logging

- **Catch exceptions at the call site.** If a dependency can throw, the direct
  caller must catch its exceptions, convert each exception to a P2P Store error
  code, log the operation, error code, and exception cause, then return that
  code. Outer layers handle and report failures using error codes only.
- **Log every error return.** Include propagated errors. State the operation,
  error code, and cause of failure. Include relevant object identifiers when
  available. Rate-limit frequent errors as needed. Document the reason for
  any other exception to this rule.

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
