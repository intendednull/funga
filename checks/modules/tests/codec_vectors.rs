//! Check the module build against the same bytes used in Stroma's native tests.
use wasmtime::{Engine, Linker, Module, Store};

#[test]
fn module_wire_format() {
    let engine = Engine::default();
    let module = Module::new(&engine, module_tests::wasm("test-codec")).unwrap();
    let mut linker = Linker::new(&engine);
    // The codec needs no host calls.
    linker.define_unknown_imports_as_traps(&module).unwrap();
    let mut store = Store::new(&engine, ());
    let instance = linker.instantiate(&mut store, &module).unwrap();
    let mut read = |name| {
        instance
            .get_typed_func::<(), u32>(&mut store, name)
            .unwrap()
            .call(&mut store, ())
            .unwrap() as usize
    };
    let start = read("codec_vectors_ptr");
    let len = read("codec_vectors_len");
    let memory = instance.get_memory(&mut store, "memory").unwrap();
    let expected = include_str!("../../../crates/funga-stroma/tests/vectors/expected.txt");
    assert_eq!(len, expected.len());
    let mut text = vec![0; expected.len()];
    memory.read(&store, start, &mut text).unwrap();
    assert_eq!(String::from_utf8(text).unwrap(), expected);
}
