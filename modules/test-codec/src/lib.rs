//! Run the native codec fixtures with the module build of Stroma.
#[path = "../../../crates/funga-stroma/tests/vectors/mod.rs"]
mod vectors;

fn samples() -> &'static str {
    static TEXT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    TEXT.get_or_init(vectors::samples)
}

// The host reads the immutable fixture through two wasm32 exports.
#[unsafe(no_mangle)]
pub extern "C" fn codec_vectors_ptr() -> u32 {
    samples().as_ptr() as u32
}

#[unsafe(no_mangle)]
pub extern "C" fn codec_vectors_len() -> u32 {
    samples().len() as u32
}

#[funga_stroma::module(name = "test-codec", exports = [])]
fn entry(_: &mut funga_stroma::Setup) -> Result<(), funga_stroma::SetupError> {
    Ok(())
}
