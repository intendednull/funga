mod vectors;
#[test]
fn wire_format() {
    assert_eq!(vectors::samples(), include_str!("vectors/expected.txt"));
}
