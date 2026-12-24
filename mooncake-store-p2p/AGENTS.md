# P2P Store development guidelines

1. If a dependency can throw, the direct caller must catch its exceptions,
   convert each exception to a P2P Store error code, log the operation, error
   code, and exception cause, then return that code. Outer layers handle and
   report failures using error codes only.
2. Log every error return, including propagated errors. State the operation,
   error code, and cause of failure. Include relevant object identifiers when
   available. Rate-limit frequent errors as needed. Document the reason for
   any other exception to this rule.
3. For each lock you define, mark the state it protects with
   `GUARDED_BY(lock_name_)` or an equivalent annotation.
4. Reuse or free a buffer only when no in-flight operation can access it again.
   Apply this rule on every exit path, including timeouts and cancellation.
5. Apply these conventions to all P2P Store code, including public C++ APIs.
   Use `snake_case` for filenames, parameters, local variables, and public
   struct fields. Use `PascalCase` for classes, structs, enum types, free
   functions, and public methods. Use `snake_case_` for class data members,
   private and protected struct fields, and private and protected methods,
   such as `build_heartbeat_request_()`. Use `UPPER_SNAKE_CASE` for constants,
   enumerators, and macros, and lowercase for namespaces. An override must
   match the base method's name exactly. For example, GoogleTest calls
   `SetUp` and `TearDown`. Follow the names required by standard library
   interfaces such as `data`, `size`, and `empty`. Keep Python binding names
   unchanged. Use clang-format 20 with the root `.clang-format` (4 spaces,
   80 columns, no automatic include sorting).
