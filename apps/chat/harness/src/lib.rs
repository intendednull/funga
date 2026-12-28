//! `chat-harness` — Shared client assembly on Stroma, deterministic multi-room
//! stepped cluster, real multi-threaded runtime cluster, and JSONL test driver.

pub mod client;
pub mod jsonl;
pub mod real_cluster;
pub mod stepped;

pub use client::{
    ClientAssembly, ClientOptions, CryptoMountOpts, CryptoReaderFace, MemFileIo, MountedCrypto, MountedRoom, PeerHost,
    RoomMemStore, RoomMountOpts, RoomNetFace, RoomReaderFace, SetCryptoConfig, StorageAccounting, WireBulkCapCheck,
    WireRelCapCheck, WireTransportFace, assemble_client, load_crypto_sym_wasm, load_crypto_sym_wasm_bytes,
    load_crypto_wasm, load_crypto_wasm_bytes, load_recorder_wasm_bytes, load_room_wasm, load_room_wasm_bytes,
    load_snoop_wasm_bytes, resolve_crypto_sym_wasm_path, resolve_crypto_wasm_path, resolve_room_wasm_path,
    room_instance_name, sha256_hex, shared_engine_for, shared_real_engine, shared_stepped_engine, stage_cached,
    sweep_seeds, wasm_dir,
};
pub use jsonl::{DriverSession, parse_crypto_mutant_name, parse_mutant_name};
pub use real_cluster::RealCluster;
pub use stepped::{
    ClassCounter, ClusterConfig, ClusterSnap, EncryptedClusterOpts, FrameOrigin, InFlightFrame, InjectChunkArgs,
    InjectClaimArgs, LinkSnap, PeerCryptoSnap, PeerSnap, RoomSnap, SendAttachmentArgs, SteppedCluster,
};
