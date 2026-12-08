;; A WASI executable: read a JSON object from stdin, GET its URL, and write the response on stdout.
(module
  (import "wasi_snapshot_preview1" "fd_read" (func $read (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "fd_write" (func $write (param i32 i32 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "environ_sizes_get" (func $env (param i32 i32) (result i32)))
  (import "agent_board" "authenticated_get" (func $get (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 4)
  (func (export "_start") (local $n i32)
    (if (call $env (i32.const 16) (i32.const 20)) (then unreachable))
    (if (i32.load (i32.const 16)) (then unreachable)) ;; No host environment or tokens.
    (i32.store (i32.const 0) (i32.const 1024)) (i32.store (i32.const 4) (i32.const 65536))
    (if (call $read (i32.const 0) (i32.const 0) (i32.const 1) (i32.const 8)) (then unreachable))
    (local.set $n (call $get (i32.const 1032) (i32.sub (i32.load (i32.const 8)) (i32.const 10)) (i32.const 131072) (i32.const 65536)))
    (if (i32.eq (local.get $n) (i32.const -1)) (then return))
    (i32.store (i32.const 0) (i32.const 131072)) (i32.store (i32.const 4) (local.get $n))
    (if (call $write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 8)) (then unreachable))))
