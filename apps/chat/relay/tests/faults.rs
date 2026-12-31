#![cfg(feature = "faults")]
use chat_proto::{Envelope, FrameClass, PROTOCOL_VERSION};
use chat_relay::{RelayAttach, RelayConfig, RelayDeliver, RelayFace, RelayForwardOutcome, RelayInbound, RelayPlugin};
use funga_stroma::{
    CallError, In, Key, Plugin, Setup, SetupError,
    faults::{Fault, Plan, sweep},
};

struct RelayWithSink;

impl Plugin for RelayWithSink {
    type Face = RelayFace;
    fn build(self, key: Key, s: &mut Setup) -> Result<RelayFace, SetupError> {
        let scope = key.child("deliver");
        let dst = s.message_in::<RelayDeliver>(&scope, 2u64);
        s.actor(|_: In<RelayDeliver>| {}, dst);
        let deliver = s.to_family_in::<RelayDeliver>(&scope);
        s.add(
            RelayPlugin {
                config: RelayConfig::default(),
                deliver,
            },
            "relay",
        )
    }
}

#[test]
fn fault_sweep_the_relay_counts_only_committed_frames() {
    sweep(
        0..std::env::var("STROMA_SEEDS").map_or(8, |s| s.parse().unwrap()),
        [
            Plan::default().once("relay/Inbound@2", Fault::Fail),
            Plan::default().once("relay/Inbound@2", Fault::Full),
        ],
        |rt| {
            let (_h, face) = rt.add(RelayWithSink, ()).unwrap();
            rt.block_on(face.attach.ask(RelayAttach {
                conn: 1,
                room: "r".into(),
                peer: "a".into(),
            }))
            .unwrap()
            .unwrap();
            rt.block_on(face.attach.ask(RelayAttach {
                conn: 2,
                room: "r".into(),
                peer: "b".into(),
            }))
            .unwrap()
            .unwrap();
            let frame = RelayInbound {
                conn: 1,
                envelope: Envelope {
                    v: PROTOCOL_VERSION,
                    room: "r".into(),
                    src: "a".into(),
                    dst: "b".into(),
                    class: FrameClass::Rel,
                    sealed_body: vec![1],
                },
            };
            assert!(matches!(
                rt.block_on(face.inbound.ask(frame.clone())).unwrap(),
                Err(CallError::Full | CallError::Failed(_))
            ));
            assert_eq!(face.counters.get().unwrap().unwrap().forwarded, 0);
            assert_eq!(
                rt.block_on(face.inbound.ask(frame)).unwrap(),
                Ok(RelayForwardOutcome::Forwarded)
            );
            assert_eq!(face.counters.get().unwrap().unwrap().forwarded, 1);
            Ok(())
        },
    )
    .unwrap();
}

#[test]
fn one_connection_cannot_bind_two_routes() {
    let rt = funga_stroma::Runtime::stepped(41);
    let (_, f) = rt.add(RelayWithSink, ()).unwrap();
    let bind = |peer: &str| {
        rt.block_on(f.attach.ask(RelayAttach {
            conn: 2,
            room: "r".into(),
            peer: peer.into(),
        }))
        .unwrap()
    };
    assert_eq!(bind("a"), Ok(None));
    assert_eq!(bind("a"), Ok(None));
    assert!(bind("b").is_err());
    rt.block_on(f.detach.ask(chat_relay::RelayDetach { conn: 2 }))
        .unwrap()
        .unwrap();
    assert_eq!(f.counters.get().unwrap().unwrap().connections, 0);
}

#[test]
fn administrative_matching_continues_past_the_first_page() {
    use chat_relay::RelayDropMatching;
    let rt = funga_stroma::Runtime::stepped(53);
    let (_, f) = rt.add(RelayWithSink, ()).unwrap();
    rt.block_on(async move {
        for conn in 0..=520u64 {
            f.attach
                .ask(RelayAttach {
                    conn,
                    room: "r".into(),
                    peer: conn.to_string(),
                })
                .await
                .unwrap();
        }
        let found = f
            .drop_matching
            .ask(RelayDropMatching {
                room: Some("r".into()),
                peer: Some("520".into()),
            })
            .await
            .unwrap();
        assert_eq!(found, vec![520]);
    })
    .unwrap();
}
