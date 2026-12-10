(module
  (memory (export "memory") 1)
  (data (i32.const 0) "{\"marker\":\"r2\"}")
  (func (export "alloc") (param i32) (result i32)
    i32.const 1024)
  (func (export "fixed_marker") (param i32 i32) (result i64)
    i64.const 15))
