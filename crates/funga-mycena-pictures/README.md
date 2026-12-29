# funga-mycena-pictures

Safe, bounded decoding and Lanczos-3 resizing of PNG, JPEG, WebP, and GIF files for
[funga-mycena](https://crates.io/crates/funga-mycena).

- `#![forbid(unsafe_code)]`, using pure-Rust decoders with SIMD/unsafe features disabled.
- Format detection by magic bytes, header dimension validation against caller `Limits` before
  allocating pixel buffers, EXIF orientation handling for JPEG, cooperative step-by-step decoding
  with wall-clock deadlines (`Decoding::step`), and panic containment (`catch_unwind`).
- `size_of` inspects stored dimensions without decoding pixels; `scale_to` resizes straight-RGBA
  buffers with a premultiplied-alpha 3-lobe Lanczos filter.

Early development: much will still change. Changes that break your code come with a new minor version (0.2, 0.3).

Licensed under either of Apache-2.0 or MIT, at your option.
