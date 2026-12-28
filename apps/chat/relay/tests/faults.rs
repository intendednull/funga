#![cfg(feature = "faults")]
use chat_proto::{Envelope, FrameClass, PROTOCOL_VERSION};
use chat_relay::{RelayConnect, RelayForwardOutcome, RelayInbound, assemble_relay};
use funga_stroma::{
    CallError,
    faults::{Fault, Plan, sweep},
};

#[test]
fn fault_sweep_the_relay_counts_only_committed_frames() {
    sweep(
        0..std::env::var("STROMA_SEEDS").map_or(8, |s| s.parse().unwrap()),
        [
            Plan::default().once("relay/Inbound@1", Fault::Fail),
            Plan::default().once("relay/Inbound@1", Fault::Full),
        ],
        |rt| {
            let face = assemble_relay(rt, Default::default()).unwrap().face;
            rt.block_on(face.connect.ask(RelayConnect {
                room: "r".into(),
                peer: "b".into(),
            }))
            .unwrap()
            .unwrap();
            let frame = RelayInbound {
                conn_peer: "a".into(),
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
            assert_eq!(face.state.get().unwrap().unwrap().stats.forwarded, 0);
            assert_eq!(
                rt.block_on(face.inbound.ask(frame)).unwrap(),
                Ok(RelayForwardOutcome::Forwarded)
            );
            assert_eq!(face.state.get().unwrap().unwrap().stats.forwarded, 1);
            Ok(())
        },
    )
    .unwrap();
}
