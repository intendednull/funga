//! Native family/log `#[derive(Inputs)]` bundle writer enforcement, numeric key sort order across
//! byte boundaries, and fail-closed bounded encoding on cold `StateBridge` and `TableBridge` rows.
use funga_stroma::{
    BoundedEncoder, CallError, Codec, DecodeError, FamilyRead, FamilySlot, In, Inputs, Key, KeyType, Kind as _,
    LogRead, LogSlot, Message, Plugin, Reader, Reply, Runtime, Setup, SetupError, State, StateData, To,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "fam-bnd/Entry@1", key = String)]
struct BundleEntry {
    v: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "fam-bnd/LogEntry@1", key = u64)]
struct BundleLogEntry {
    msg: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "fam-bnd/Cmd@1", key = (), reply = Result<u64, CallError>)]
enum BundleCmd {
    Seed(u32),
    Len,
}

#[derive(Inputs)]
struct FamLogBundle {
    fam: FamilySlot<BundleEntry>,
    log: LogSlot<BundleLogEntry>,
    fam_r: FamilyRead<BundleEntry>,
    #[allow(dead_code)]
    log_r: LogRead<BundleLogEntry>,
}

#[test]
fn inputs_bundle_with_family_and_log_slot_refuses_duplicate_writer() {
    let rt = Runtime::stepped(321);

    struct GoodBundlePlugin;
    struct GoodBundleFace {
        cmd: To<BundleCmd>,
        fam_r: FamilyRead<BundleEntry>,
        log_r: LogRead<BundleLogEntry>,
    }
    impl Plugin for GoodBundlePlugin {
        type Face = GoodBundleFace;
        fn build(self, _k: Key, s: &mut Setup) -> Result<GoodBundleFace, SetupError> {
            let fam = s.family_slot::<BundleEntry>(());
            let log = s.log::<BundleLogEntry>();
            let cmd = s.message::<BundleCmd>(());
            async fn on_good_bundle(
                m: In<BundleCmd>,
                b: FamLogBundle,
            ) -> Result<Reply<Result<u64, CallError>>, CallError> {
                match m.into_inner() {
                    BundleCmd::Seed(keys) => {
                        for i in 0..keys {
                            b.fam.put(format!("k{i}"), BundleEntry { v: u64::from(i) + 1 })?;
                        }
                        let seq = b.log.append(BundleLogEntry { msg: "ok".into() })?;
                        Ok(Reply(Ok(seq)))
                    }
                    BundleCmd::Len => Ok(Reply(Ok(b.fam_r.len().await as u64))),
                }
            }
            s.actor(
                on_good_bundle,
                (
                    cmd,
                    FamLogBundleWiring {
                        fam,
                        log,
                        fam_r: fam.read_only(),
                        log_r: log.read_only(),
                    },
                ),
            );
            Ok(GoodBundleFace {
                cmd,
                fam_r: fam.read_only(),
                log_r: log.read_only(),
            })
        }
    }

    let (h_ok, okf) = rt.add(GoodBundlePlugin, ()).expect("GoodBundlePlugin");
    let seq = rt.block_on(okf.cmd.ask(BundleCmd::Seed(4))).unwrap().unwrap().unwrap();
    assert_eq!(seq, 1);
    assert_eq!(rt.family_len(okf.fam_r), 4);
    assert_eq!(rt.log_entries(okf.log_r).len(), 1);
    rt.remove(h_ok);

    // Two actors sharing the same FamilySlot/LogSlot via #[derive(Inputs)] must fail setup.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
    #[message(name = "fam-bnd/DupTrig@1", key = String, reply = ())]
    struct DupTrig;
    struct DupBundlePlugin;
    impl Plugin for DupBundlePlugin {
        type Face = ();
        fn build(self, _k: Key, s: &mut Setup) -> Result<(), SetupError> {
            let fam = s.family_slot::<BundleEntry>(());
            let log = s.log::<BundleLogEntry>();
            let c1 = s.message::<DupTrig>("a");
            let c2 = s.message::<DupTrig>("b");
            let w = FamLogBundleWiring {
                fam,
                log,
                fam_r: fam.read_only(),
                log_r: log.read_only(),
            };
            s.actor(|_m: In<DupTrig>, _b: FamLogBundle| Reply(()), (c1, w));
            s.actor(|_m: In<DupTrig>, _b: FamLogBundle| Reply(()), (c2, w));
            Ok(())
        }
    }
    assert!(
        rt.add(DupBundlePlugin, ()).is_err(),
        "two actors sharing FamilySlot/LogSlot via #[derive(Inputs)] must fail setup"
    );
    rt.shutdown();
}

#[test]
fn numeric_keys_sort_in_value_order_across_byte_boundaries() {
    #[derive(Debug, Clone, Default, PartialEq, Eq, State)]
    #[state(name = "num-ord/Row@1", key = u64)]
    struct NumRow {
        seq: u64,
        body: String,
    }

    let nums = [1u64, 255, 256, 65535, 65536];
    let mut be_sorted: Vec<(Vec<u8>, u64)> = nums.iter().map(|&n| (n.encode_sort_key(), n)).collect();
    be_sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let be_order: Vec<u64> = be_sorted.into_iter().map(|(_, n)| n).collect();
    assert_eq!(be_order, vec![1, 255, 256, 65535, 65536]);

    // Wire key encoding and sort key encoding share the same order-preserving bytes.
    for &n in &nums {
        assert_eq!(n.encode_key(), n.encode_sort_key());
    }

    #[derive(Clone, Message)]
    #[message(name = "num-ord/Seed@1", key = (), reply = ())]
    struct OrdSeed;
    struct OrdPlugin;
    impl Plugin for OrdPlugin {
        type Face = (To<OrdSeed>, FamilyRead<NumRow>);
        fn build(self, _k: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
            let fam = s.family_slot::<NumRow>(());
            let seed = s.message::<OrdSeed>(());
            s.actor(
                |_m: In<OrdSeed>, fam: FamilySlot<NumRow>| -> Reply<()> {
                    for n in [65536u64, 255, 1, 65535, 256] {
                        let _ = fam.put(
                            n,
                            NumRow {
                                seq: n,
                                body: format!("n{n}"),
                            },
                        );
                    }
                    Reply(())
                },
                (seed, fam),
            );
            Ok((seed, fam.read_only()))
        }
    }
    let rt = Runtime::stepped(5036);
    let (h, (seed, fam)) = rt.add(OrdPlugin, "ord").expect("OrdPlugin");
    rt.block_on(seed.ask(OrdSeed)).unwrap().unwrap();
    let got: Vec<u64> = rt
        .block_on(fam.range_values_limited(.., 10))
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(got, vec![1, 255, 256, 65535, 65536]);
    let after_255: Vec<u64> = rt
        .block_on(fam.range_values_after(&255, 10))
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(after_255, vec![256, 65535, 65536]);
    rt.remove(h);
    rt.shutdown();

    // Direct System::family_put_raw preserves numeric order across byte boundaries.
    let (rt_seam, _exec) = funga_stroma_core::rt_test::test_rt(5037);
    let sys = funga_stroma_core::System::new(rt_seam);
    let scope = sys.new_scope(sys.root, "ord-owner", None);
    let writer = sys.new_actor("writer", scope).id;
    let ns = funga_stroma_core::system::managed_family_ns(b"ord");
    let raw_fam = sys.family_scoped("num-ord/Raw@1", &ns);
    sys.claim_family_owner(&raw_fam, scope).expect("owner");
    sys.claim_family_writer(&raw_fam, writer).expect("writer");
    for &n in &[65536u64, 255, 1, 65535, 256] {
        sys.family_put_raw(&raw_fam, writer, n.encode_key(), &[1u8])
            .expect("family_put_raw");
    }
    let opts = funga_stroma_core::FamilyRangeOpts {
        limit: 16,
        from_end: false,
        descending: false,
        keys_only: true,
        max_bytes: 0,
    };
    let keys: Vec<u64> = sys
        .family_range_raw(
            &raw_fam,
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
            opts,
            None,
            None,
        )
        .expect("range")
        .into_iter()
        .map(|it| u64::decode_key(&it.key).unwrap())
        .collect();
    assert_eq!(keys, vec![1, 255, 256, 65535, 65536]);
}

#[test]
fn cold_native_typed_row_refuses_without_encoding_and_producer_warms_cache() {
    use funga_stroma_core::chan::state::CellOps;

    static COLD_ENCODE_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TrackedBlob(Vec<u8>);

    impl StateData for TrackedBlob {}

    impl Codec for TrackedBlob {
        const SHAPE_FP: u64 = funga_stroma::fp_tag("test:TrackedBlob:v1");
        fn encode(&self, out: &mut Vec<u8>) {
            COLD_ENCODE_CALLS.fetch_add(1, Ordering::SeqCst);
            self.0.encode(out);
        }
        fn encoded_len(&self) -> Option<usize> {
            self.0.encoded_len()
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            Ok(Self(Vec::<u8>::decode(r)?))
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "cold-row/Big@1", key = u64)]
    struct ColdBigRow {
        tag: u64,
        blob: TrackedBlob,
    }

    let (rt_core, _exec) = funga_stroma_core::rt_test::test_rt(5041);
    let sys = funga_stroma_core::System::new(rt_core);
    let scope = sys.new_scope(sys.root, "cold-owner", None);
    let ns = funga_stroma_core::system::managed_family_ns(b"cold");
    let core = sys
        .declare_state_core::<ColdBigRow>(scope, funga_stroma_core::Visibility::Exported, &ns, 1u64)
        .expect("declare_state_core");
    let cell = core
        .chan
        .downcast_ref::<Arc<funga_stroma_core::chan::state::SnapCell<ColdBigRow>>>()
        .expect("SnapCell<ColdBigRow>")
        .clone();

    // Direct SnapCell write leaves StateBridge cache cold.
    COLD_ENCODE_CALLS.store(0, Ordering::SeqCst);
    cell.put(
        ColdBigRow {
            tag: 7,
            blob: TrackedBlob(vec![0xAB; 256 * 1024]),
        },
        None,
    );
    assert_eq!(COLD_ENCODE_CALLS.load(Ordering::SeqCst), 0);

    let fam = sys.family_scoped(ColdBigRow::NAME, &ns);
    let tight_opts = funga_stroma_core::FamilyRangeOpts {
        limit: 16,
        from_end: false,
        descending: false,
        keys_only: false,
        max_bytes: 2048,
    };
    let res = sys.family_range_stream(
        &fam,
        (
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
        ),
        tight_opts,
        None,
        None,
        |_| Ok(true),
        |_, _| Ok(()),
    );
    assert!(matches!(res, Err(CallError::OutOfMemory)), "got {res:?}");
    assert_eq!(
        COLD_ENCODE_CALLS.load(Ordering::SeqCst),
        0,
        "cold refusal must not call Codec::encode"
    );

    // Producer family_put_state pre-warms StateBridge cache once on write.
    let ns_warm = funga_stroma_core::system::managed_family_ns(b"warm");
    let fam_warm = sys.family_scoped(ColdBigRow::NAME, &ns_warm);
    let writer = sys.new_actor("writer", scope).id;
    sys.claim_family_owner(&fam_warm, scope).expect("owner");
    sys.claim_family_writer(&fam_warm, writer).expect("writer");

    COLD_ENCODE_CALLS.store(0, Ordering::SeqCst);
    sys.family_put_state::<ColdBigRow>(
        &fam_warm,
        writer,
        1u64,
        ColdBigRow {
            tag: 9,
            blob: TrackedBlob(vec![0xCD; 256 * 1024]),
        },
    )
    .expect("family_put_state");
    assert_eq!(
        COLD_ENCODE_CALLS.load(Ordering::SeqCst),
        2,
        "producer write encodes once to pre-warm cache and once for stepped write check"
    );

    // Subsequent refused and accepted reads trigger zero additional encodes.
    COLD_ENCODE_CALLS.store(0, Ordering::SeqCst);
    let res_refused = sys.family_range_stream(
        &fam_warm,
        (
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
        ),
        tight_opts,
        None,
        None,
        |_| Ok(true),
        |_, _| Ok(()),
    );
    assert!(matches!(res_refused, Err(CallError::OutOfMemory)));
    assert_eq!(COLD_ENCODE_CALLS.load(Ordering::SeqCst), 0);

    let mut got_len = 0usize;
    let big_opts = funga_stroma_core::FamilyRangeOpts {
        max_bytes: 512 * 1024,
        ..tight_opts
    };
    sys.family_range_stream(
        &fam_warm,
        (
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
            funga_stroma_core::FamilyRangeRawBound::Unbounded,
        ),
        big_opts,
        None,
        None,
        |_| Ok(true),
        |_, v| {
            got_len = v.map_or(0, |b| b.len());
            Ok(())
        },
    )
    .expect("warm read under 512 KiB budget succeeds");
    assert!(got_len > 256 * 1024);
    assert_eq!(COLD_ENCODE_CALLS.load(Ordering::SeqCst), 0);
}

#[test]
fn cold_rows_with_unknown_encoded_len_never_allocate_past_bound() {
    use funga_stroma_core::chan::state::CellOps;

    static STREAM_PEAK_CAP: AtomicUsize = AtomicUsize::new(0);
    static STREAM_CHUNKS_OK: AtomicUsize = AtomicUsize::new(0);
    static STREAM_UNBOUNDED_ENCODE_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct StreamNoLenBlob(Vec<u8>);
    impl StateData for StreamNoLenBlob {}
    impl Codec for StreamNoLenBlob {
        fn encode(&self, out: &mut Vec<u8>) {
            STREAM_UNBOUNDED_ENCODE_CALLS.fetch_add(1, Ordering::SeqCst);
            self.0.encode(out);
        }
        fn encoded_len(&self) -> Option<usize> {
            None
        }
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
            out.write_u32(self.0.len() as u32)?;
            STREAM_PEAK_CAP.fetch_max(out.capacity(), Ordering::SeqCst);
            for chunk in self.0.chunks(1024) {
                out.write_bytes(chunk)?;
                STREAM_CHUNKS_OK.fetch_add(1, Ordering::SeqCst);
                STREAM_PEAK_CAP.fetch_max(out.capacity(), Ordering::SeqCst);
            }
            Ok(true)
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            Ok(Self(Vec::<u8>::decode(r)?))
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "nolen/StreamRow@1", key = u64)]
    struct StreamNoLenRow {
        tag: u64,
        blob: StreamNoLenBlob,
    }

    static OPAQUE_ENCODE_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct OpaqueNoLenBlob(Vec<u8>);
    impl StateData for OpaqueNoLenBlob {}
    impl Codec for OpaqueNoLenBlob {
        fn encode(&self, out: &mut Vec<u8>) {
            OPAQUE_ENCODE_CALLS.fetch_add(1, Ordering::SeqCst);
            self.0.encode(out);
        }
        fn encoded_len(&self) -> Option<usize> {
            None
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            Ok(Self(Vec::<u8>::decode(r)?))
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq, State)]
    #[state(name = "nolen/OpaqueRow@1", key = u64)]
    struct OpaqueNoLenRow {
        tag: u64,
        blob: OpaqueNoLenBlob,
    }

    let probe_stream = StreamNoLenRow {
        tag: 1,
        blob: StreamNoLenBlob(vec![0x11; 256 * 1024]),
    };
    assert_eq!(probe_stream.encoded_len(), None);
    let probe_opaque = OpaqueNoLenRow {
        tag: 2,
        blob: OpaqueNoLenBlob(vec![0x22; 256 * 1024]),
    };
    assert_eq!(probe_opaque.encoded_len(), None);

    let (rt_core, _exec) = funga_stroma_core::rt_test::test_rt(5045);
    let sys = funga_stroma_core::System::new(rt_core);
    let scope = sys.new_scope(sys.root, "nolen-owner", None);

    // Streaming manual Codec stops within max_bytes = 4096 without calling encode().
    {
        let ns = funga_stroma_core::system::managed_family_ns(b"stream-cold");
        let core = sys
            .declare_state_core::<StreamNoLenRow>(scope, funga_stroma_core::Visibility::Exported, &ns, 1u64)
            .expect("declare StreamNoLenRow");
        let cell = core
            .chan
            .downcast_ref::<Arc<funga_stroma_core::chan::state::SnapCell<StreamNoLenRow>>>()
            .expect("SnapCell<StreamNoLenRow>")
            .clone();
        cell.put(probe_stream.clone(), None);

        STREAM_PEAK_CAP.store(0, Ordering::SeqCst);
        STREAM_CHUNKS_OK.store(0, Ordering::SeqCst);
        STREAM_UNBOUNDED_ENCODE_CALLS.store(0, Ordering::SeqCst);

        let fam = sys.family_scoped(StreamNoLenRow::NAME, &ns);
        let tight = funga_stroma_core::FamilyRangeOpts {
            limit: 8,
            from_end: false,
            descending: false,
            keys_only: false,
            max_bytes: 4096,
        };
        let res = sys.family_range_stream(
            &fam,
            (
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
            ),
            tight,
            None,
            None,
            |_| Ok(true),
            |_, _| Ok(()),
        );
        assert!(matches!(res, Err(CallError::OutOfMemory)), "got {res:?}");
        assert_eq!(STREAM_UNBOUNDED_ENCODE_CALLS.load(Ordering::SeqCst), 0);
        assert!(STREAM_PEAK_CAP.load(Ordering::SeqCst) <= 4096);
        assert!(STREAM_CHUNKS_OK.load(Ordering::SeqCst) <= 4);

        let mut got_bytes = Vec::new();
        let big = funga_stroma_core::FamilyRangeOpts {
            max_bytes: 512 * 1024,
            ..tight
        };
        sys.family_range_stream(
            &fam,
            (
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
            ),
            big,
            None,
            None,
            |_| Ok(true),
            |_, v| {
                got_bytes = v.expect("val").to_vec();
                Ok(())
            },
        )
        .expect("512 KiB budget succeeds");
        assert_eq!(StreamNoLenRow::from_bytes(&got_bytes).expect("decode"), probe_stream);
        assert_eq!(STREAM_UNBOUNDED_ENCODE_CALLS.load(Ordering::SeqCst), 0);
    }

    // Opaque manual Codec (encoded_len() -> None, no encode_bounded) fails closed when cold,
    // and works from pre-warmed cache after producer family_put_state.
    {
        let ns = funga_stroma_core::system::managed_family_ns(b"opaque-cold");
        let core = sys
            .declare_state_core::<OpaqueNoLenRow>(scope, funga_stroma_core::Visibility::Exported, &ns, 1u64)
            .expect("declare OpaqueNoLenRow");
        let cell = core
            .chan
            .downcast_ref::<Arc<funga_stroma_core::chan::state::SnapCell<OpaqueNoLenRow>>>()
            .expect("SnapCell<OpaqueNoLenRow>")
            .clone();
        OPAQUE_ENCODE_CALLS.store(0, Ordering::SeqCst);
        cell.put(probe_opaque.clone(), None);
        assert_eq!(OPAQUE_ENCODE_CALLS.load(Ordering::SeqCst), 0);

        let fam = sys.family_scoped(OpaqueNoLenRow::NAME, &ns);
        let tight = funga_stroma_core::FamilyRangeOpts {
            limit: 8,
            from_end: false,
            descending: false,
            keys_only: false,
            max_bytes: 4096,
        };
        let res = sys.family_range_stream(
            &fam,
            (
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
            ),
            tight,
            None,
            None,
            |_| Ok(true),
            |_, _| Ok(()),
        );
        assert!(matches!(res, Err(CallError::OutOfMemory)), "got {res:?}");
        assert_eq!(OPAQUE_ENCODE_CALLS.load(Ordering::SeqCst), 0);

        let ns_warm = funga_stroma_core::system::managed_family_ns(b"opaque-warm");
        let fam_warm = sys.family_scoped(OpaqueNoLenRow::NAME, &ns_warm);
        let writer = sys.new_actor("opaque-writer", scope).id;
        sys.claim_family_owner(&fam_warm, scope).expect("owner");
        sys.claim_family_writer(&fam_warm, writer).expect("writer");
        let small = OpaqueNoLenRow {
            tag: 99,
            blob: OpaqueNoLenBlob(vec![0x55; 200]),
        };
        sys.family_put_state::<OpaqueNoLenRow>(&fam_warm, writer, 1u64, small.clone())
            .expect("put small");
        OPAQUE_ENCODE_CALLS.store(0, Ordering::SeqCst);

        let mut got_small = Vec::new();
        sys.family_range_stream(
            &fam_warm,
            (
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
            ),
            tight,
            None,
            None,
            |_| Ok(true),
            |_, v| {
                got_small = v.expect("small val").to_vec();
                Ok(())
            },
        )
        .expect("pre-warmed small row succeeds");
        assert_eq!(OpaqueNoLenRow::from_bytes(&got_small).expect("decode"), small);
        assert_eq!(OPAQUE_ENCODE_CALLS.load(Ordering::SeqCst), 0);

        sys.family_put_state::<OpaqueNoLenRow>(&fam_warm, writer, 2u64, probe_opaque)
            .expect("put big");
        OPAQUE_ENCODE_CALLS.store(0, Ordering::SeqCst);
        let res_big = sys.family_range_stream(
            &fam_warm,
            (
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
                funga_stroma_core::FamilyRangeRawBound::Unbounded,
            ),
            tight,
            None,
            None,
            |_| Ok(true),
            |_, _| Ok(()),
        );
        assert!(matches!(res_big, Err(CallError::OutOfMemory)));
        assert_eq!(OPAQUE_ENCODE_CALLS.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn table_bridge_with_unknown_encoded_len_never_allocates_past_bound() {
    use funga_stroma_core::chan::state::{CellMutate, CellOps, SharedB};
    use funga_stroma_core::chan::table::{Table, TableValue};
    use funga_stroma_core::kind::{Kind as CoreKind, StateKind as CoreStateKind, StateShape};

    static TBL_STREAM_PEAK_CAP: AtomicUsize = AtomicUsize::new(0);
    static TBL_STREAM_CHUNKS_OK: AtomicUsize = AtomicUsize::new(0);
    static TBL_STREAM_BOUNDED_CALLS: AtomicUsize = AtomicUsize::new(0);
    static TBL_STREAM_UNBOUNDED_CALLS: AtomicUsize = AtomicUsize::new(0);
    static TBL_OPAQUE_UNBOUNDED_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum MixedTableEntry {
        StreamNoLen(Vec<u8>),
        KnownLen(Vec<u8>),
    }

    impl Codec for MixedTableEntry {
        fn encode(&self, out: &mut Vec<u8>) {
            TBL_STREAM_UNBOUNDED_CALLS.fetch_add(1, Ordering::SeqCst);
            match self {
                Self::StreamNoLen(b) => {
                    out.push(0);
                    b.encode(out);
                }
                Self::KnownLen(b) => {
                    out.push(1);
                    b.encode(out);
                }
            }
        }
        fn encoded_len(&self) -> Option<usize> {
            match self {
                Self::StreamNoLen(_) => None,
                Self::KnownLen(b) => Some(1 + 4 + b.len()),
            }
        }
        fn encode_bounded(&self, out: &mut BoundedEncoder) -> Result<bool, CallError> {
            TBL_STREAM_BOUNDED_CALLS.fetch_add(1, Ordering::SeqCst);
            match self {
                Self::StreamNoLen(b) => {
                    out.write_u8(0)?;
                    out.write_u32(b.len() as u32)?;
                    TBL_STREAM_PEAK_CAP.fetch_max(out.capacity(), Ordering::SeqCst);
                    for chunk in b.chunks(1024) {
                        out.write_bytes(chunk)?;
                        TBL_STREAM_CHUNKS_OK.fetch_add(1, Ordering::SeqCst);
                        TBL_STREAM_PEAK_CAP.fetch_max(out.capacity(), Ordering::SeqCst);
                    }
                    Ok(true)
                }
                Self::KnownLen(b) => {
                    out.write_u8(1)?;
                    out.write_u32(b.len() as u32)?;
                    out.write_bytes(b)?;
                    TBL_STREAM_PEAK_CAP.fetch_max(out.capacity(), Ordering::SeqCst);
                    Ok(true)
                }
            }
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match u8::decode(r)? {
                0 => Ok(Self::StreamNoLen(Vec::<u8>::decode(r)?)),
                1 => Ok(Self::KnownLen(Vec::<u8>::decode(r)?)),
                t => Err(DecodeError(format!("bad MixedTableEntry tag {t}"))),
            }
        }
    }

    struct StreamTableState(Table<MixedTableEntry>);
    impl Default for StreamTableState {
        fn default() -> Self {
            Self(Table::new())
        }
    }
    impl TableValue for StreamTableState {
        type V = MixedTableEntry;
        fn table(&self) -> &Table<MixedTableEntry> {
            &self.0
        }
        fn table_mut(&mut self) -> &mut Table<MixedTableEntry> {
            &mut self.0
        }
    }
    impl CoreKind for StreamTableState {
        const NAME: &'static str = "tbl-bnd/StreamTable@1";
        type Key = u64;
        type Shape = StateShape;
    }
    impl CoreStateKind for StreamTableState {
        type Backing = SharedB;
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct OpaqueTableEntry(Vec<u8>);
    impl Codec for OpaqueTableEntry {
        fn encode(&self, out: &mut Vec<u8>) {
            TBL_OPAQUE_UNBOUNDED_CALLS.fetch_add(1, Ordering::SeqCst);
            self.0.encode(out);
        }
        fn encoded_len(&self) -> Option<usize> {
            None
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            Ok(Self(Vec::<u8>::decode(r)?))
        }
    }

    struct OpaqueTableState(Table<OpaqueTableEntry>);
    impl Default for OpaqueTableState {
        fn default() -> Self {
            Self(Table::new())
        }
    }
    impl TableValue for OpaqueTableState {
        type V = OpaqueTableEntry;
        fn table(&self) -> &Table<OpaqueTableEntry> {
            &self.0
        }
        fn table_mut(&mut self) -> &mut Table<OpaqueTableEntry> {
            &mut self.0
        }
    }
    impl CoreKind for OpaqueTableState {
        const NAME: &'static str = "tbl-bnd/OpaqueTable@1";
        type Key = u64;
        type Shape = StateShape;
    }
    impl CoreStateKind for OpaqueTableState {
        type Backing = SharedB;
    }

    let (rt_core, _exec) = funga_stroma_core::rt_test::test_rt(5046);
    let sys = funga_stroma_core::System::new(rt_core);
    let scope = sys.new_scope(sys.root, "tbl-owner", None);

    sys.bridge_table::<StreamTableState>();
    sys.bridge_table::<OpaqueTableState>();

    let stream_ref = sys.state_in::<StreamTableState>(scope, funga_stroma_core::Visibility::Exported, 1u64);
    let stream_cell = stream_ref
        .core
        .chan
        .downcast_ref::<Arc<funga_stroma_core::chan::state::SharedCell<StreamTableState>>>()
        .expect("SharedCell<StreamTableState>")
        .clone();
    stream_cell.put(StreamTableState::default(), None);
    let stream_fam = sys.family_scoped(StreamTableState::NAME, &[]);
    let unbounded = (
        funga_stroma_core::FamilyRangeRawBound::Unbounded,
        funga_stroma_core::FamilyRangeRawBound::Unbounded,
    );

    // 1. Framing-only overflow preflight refuses before encoding.
    stream_cell.modify_if(
        |st| {
            st.0.upsert(vec![b'k'; 40], MixedTableEntry::StreamNoLen(vec![1; 8]));
            st.0.upsert(vec![b'm'; 40], MixedTableEntry::StreamNoLen(vec![2; 8]));
            true
        },
        None,
    );
    TBL_STREAM_PEAK_CAP.store(0, Ordering::SeqCst);
    TBL_STREAM_CHUNKS_OK.store(0, Ordering::SeqCst);
    TBL_STREAM_BOUNDED_CALLS.store(0, Ordering::SeqCst);
    TBL_STREAM_UNBOUNDED_CALLS.store(0, Ordering::SeqCst);
    let res_framing = sys.family_range_stream(
        &stream_fam,
        unbounded.clone(),
        funga_stroma_core::FamilyRangeOpts {
            limit: 8,
            from_end: false,
            descending: false,
            keys_only: false,
            max_bytes: 64,
        },
        None,
        None,
        |_| Ok(true),
        |_, _| Ok(()),
    );
    assert!(
        matches!(res_framing, Err(CallError::OutOfMemory)),
        "got {res_framing:?}"
    );
    assert_eq!(TBL_STREAM_BOUNDED_CALLS.load(Ordering::SeqCst), 0);
    assert_eq!(TBL_STREAM_UNBOUNDED_CALLS.load(Ordering::SeqCst), 0);

    // 2. Mixed unknown-length + known-length entries still refuse in preflight.
    stream_cell.put(StreamTableState::default(), None);
    stream_cell.modify_if(
        |st| {
            st.0.upsert(b"u0".to_vec(), MixedTableEntry::StreamNoLen(vec![0xAA; 16]));
            st.0.upsert(b"k1".to_vec(), MixedTableEntry::KnownLen(vec![0xBB; 8192]));
            true
        },
        None,
    );
    TBL_STREAM_BOUNDED_CALLS.store(0, Ordering::SeqCst);
    TBL_STREAM_UNBOUNDED_CALLS.store(0, Ordering::SeqCst);
    let res_mixed = sys.family_range_stream(
        &stream_fam,
        unbounded.clone(),
        funga_stroma_core::FamilyRangeOpts {
            limit: 8,
            from_end: false,
            descending: false,
            keys_only: false,
            max_bytes: 4096,
        },
        None,
        None,
        |_| Ok(true),
        |_, _| Ok(()),
    );
    assert!(matches!(res_mixed, Err(CallError::OutOfMemory)), "got {res_mixed:?}");
    assert_eq!(TBL_STREAM_BOUNDED_CALLS.load(Ordering::SeqCst), 0);
    assert_eq!(TBL_STREAM_UNBOUNDED_CALLS.load(Ordering::SeqCst), 0);

    // 3. Streaming unknown-length entry stops at <= 4096 B and matches latest() under 512 KiB.
    stream_cell.put(StreamTableState::default(), None);
    stream_cell.modify_if(
        |st| {
            st.0.upsert(b"small".to_vec(), MixedTableEntry::KnownLen(vec![0x11; 32]));
            st.0.upsert(b"huge".to_vec(), MixedTableEntry::StreamNoLen(vec![0x22; 256 * 1024]));
            true
        },
        None,
    );
    TBL_STREAM_PEAK_CAP.store(0, Ordering::SeqCst);
    TBL_STREAM_CHUNKS_OK.store(0, Ordering::SeqCst);
    TBL_STREAM_BOUNDED_CALLS.store(0, Ordering::SeqCst);
    TBL_STREAM_UNBOUNDED_CALLS.store(0, Ordering::SeqCst);
    let tight = funga_stroma_core::FamilyRangeOpts {
        limit: 8,
        from_end: false,
        descending: false,
        keys_only: false,
        max_bytes: 4096,
    };
    let res_stream_tight = sys.family_range_stream(
        &stream_fam,
        unbounded.clone(),
        tight,
        None,
        None,
        |_| Ok(true),
        |_, _| Ok(()),
    );
    assert!(matches!(res_stream_tight, Err(CallError::OutOfMemory)));
    assert_eq!(TBL_STREAM_UNBOUNDED_CALLS.load(Ordering::SeqCst), 0);
    assert!(TBL_STREAM_PEAK_CAP.load(Ordering::SeqCst) <= 4096);
    assert!(TBL_STREAM_CHUNKS_OK.load(Ordering::SeqCst) <= 4);

    let mut got_table_bytes = Vec::new();
    sys.family_range_stream(
        &stream_fam,
        unbounded.clone(),
        funga_stroma_core::FamilyRangeOpts {
            max_bytes: 512 * 1024,
            ..tight
        },
        None,
        None,
        |_| Ok(true),
        |_, v| {
            got_table_bytes = v.expect("table bytes").to_vec();
            Ok(())
        },
    )
    .expect("512 KiB budget succeeds");
    assert_eq!(TBL_STREAM_UNBOUNDED_CALLS.load(Ordering::SeqCst), 0);
    let erased = sys.erased(&stream_ref.core).expect("TableBridge installed");
    let latest_bytes = match erased {
        funga_stroma_core::erased::Erased::State(st) => st.latest().expect("latest").1.to_vec(),
        _ => panic!("expected Erased::State(TableBridge)"),
    };
    assert_eq!(got_table_bytes, latest_bytes);

    // 4. Opaque manual codec entry fails closed under both tight and generous budgets.
    let opaque_ref = sys.state_in::<OpaqueTableState>(scope, funga_stroma_core::Visibility::Exported, 1u64);
    let opaque_cell = opaque_ref
        .core
        .chan
        .downcast_ref::<Arc<funga_stroma_core::chan::state::SharedCell<OpaqueTableState>>>()
        .expect("SharedCell<OpaqueTableState>")
        .clone();
    opaque_cell.put(OpaqueTableState::default(), None);
    opaque_cell.modify_if(
        |st| {
            st.0.upsert(b"opaque".to_vec(), OpaqueTableEntry(vec![0x77; 256 * 1024]));
            true
        },
        None,
    );
    let opaque_fam = sys.family_scoped(OpaqueTableState::NAME, &[]);
    TBL_OPAQUE_UNBOUNDED_CALLS.store(0, Ordering::SeqCst);
    for limit in [4096usize, 512 * 1024] {
        let res_opaque = sys.family_range_stream(
            &opaque_fam,
            unbounded.clone(),
            funga_stroma_core::FamilyRangeOpts {
                limit: 8,
                from_end: false,
                descending: false,
                keys_only: false,
                max_bytes: limit,
            },
            None,
            None,
            |_| Ok(true),
            |_, _| Ok(()),
        );
        assert!(matches!(res_opaque, Err(CallError::OutOfMemory)));
        assert_eq!(TBL_OPAQUE_UNBOUNDED_CALLS.load(Ordering::SeqCst), 0);
    }
}
