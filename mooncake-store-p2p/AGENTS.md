# P2P Store development guidelines

1. Catch dependency exceptions at the direct call site. Release resources,
   restore a recoverable state, and return an existing P2P Store error code.
   Outer layers handle and report failures through error codes.
2. Log every error return at error level, including propagated errors. Include
   the operation, relevant object identifiers, and error code. When catching an
   exception, include its cause. Rate-limit frequent errors as needed. Document
   the reason for any other exception to this rule.
3. Identify the lock protecting each piece of shared state and the owner of
   each asynchronous resource. After a timeout, reuse or free a buffer only
   once in-flight operations can no longer access it.
4. Use `snake_case` for filenames, parameters, locals, and public struct fields.
   Use `PascalCase` for classes, structs, enum types, free functions, and public
   methods. Use `snake_case_` for class data members and private or protected
   methods, such as `build_heartbeat_request_()`. Use `UPPER_SNAKE_CASE` for
   constants, enumerators, and macros, and lowercase for namespaces. Preserve
   existing public C++ and Python APIs, required overrides (including `SetUp`
   and `TearDown`), RPC names, configuration keys, serialized names, external
   metric names, standard library conventions such as `data`, `size`, and
   `empty`, and third-party code. Use clang-format 20 with the root
   `.clang-format` (4 spaces, 80 columns, no automatic include sorting).
