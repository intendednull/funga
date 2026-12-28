//! Test module that checks cross-module family, private-state, and private-message isolation
//! at runtime without grants.
use funga_stroma::{Codec, In, Reply, Setup};
use test_runtime_types::{IsolationCmd, PrivState};

fn priv_key(mid: u32) -> Vec<u8> {
    let mut k = vec![0xFFu8];
    k.extend_from_slice(&mid.to_le_bytes());
    k
}

fn priv_ns(mid: u32) -> Vec<u8> {
    let mut ns = Vec::with_capacity(6);
    ns.push(0xFEu8);
    ns.push(1u8);
    ns.extend_from_slice(&mid.to_le_bytes());
    ns
}

fn managed_ns(scope: &[u8]) -> Vec<u8> {
    let mut ns = Vec::with_capacity(1 + scope.len());
    ns.push(0xFDu8);
    ns.extend_from_slice(scope);
    ns
}

async fn on_isolation_cmd(m: In<IsolationCmd>) -> Reply<String> {
    use funga_stroma::guest_rt as g;
    let out = match m.into_inner() {
        IsolationCmd::Overwrite { kind, bytes } => match g::family_open_raw_async(&kind, &[], true).await {
            Ok(fh) => format!("open=ok put={:?}", g::family_put_raw_async(fh, &[], &bytes).await),
            Err(e) => format!("open={e:?}"),
        },
        IsolationCmd::OverwriteManaged {
            kind,
            scope,
            key,
            bytes,
        } => {
            let ns = managed_ns(&scope);
            match g::family_open_raw_async(&kind, &ns, true).await {
                Ok(fh) => format!("open=ok put={:?}", g::family_put_raw_async(fh, &key, &bytes).await),
                Err(e) => format!("open={e:?}"),
            }
        }
        IsolationCmd::Remove { kind } => match g::family_open_raw_async(&kind, &[], true).await {
            Ok(fh) => format!("open=ok remove={:?}", g::family_remove_raw_async(fh, &[]).await),
            Err(e) => format!("open={e:?}"),
        },
        IsolationCmd::RemoveManaged { kind, scope, key } => {
            let ns = managed_ns(&scope);
            match g::family_open_raw_async(&kind, &ns, true).await {
                Ok(fh) => format!("open=ok remove={:?}", g::family_remove_raw_async(fh, &key).await),
                Err(e) => format!("open={e:?}"),
            }
        }
        IsolationCmd::ReadPriv { kind } => {
            let mut found = Vec::new();
            for mid in 0u32..64 {
                let pk = priv_key(mid);
                if let Ok(fh) = g::family_open_raw_async(&kind, &[], false).await
                    && let Ok(h) = g::family_open_slot_raw_async(fh, &kind, 0, &pk).await
                    && let Ok(Some(b)) = g::read_raw_async(h).await
                {
                    let v = PrivState::from_bytes(&b).map(|s| s.0).ok();
                    found.push(format!("mid{mid}={v:?}"));
                }
                let pns = priv_ns(mid);
                if let Ok(fh) = g::family_open_raw_async(&kind, &pns, false).await
                    && let Ok(h) = g::family_open_slot_raw_async(fh, &kind, 0, &[]).await
                    && let Ok(Some(b)) = g::read_raw_async(h).await
                {
                    let v = PrivState::from_bytes(&b).map(|s| s.0).ok();
                    found.push(format!("pns{mid}={v:?}"));
                }
            }
            format!("found=[{}]", found.join(","))
        }
        IsolationCmd::WritePriv { kind, bytes } => {
            let mut res = Vec::new();
            for mid in 0u32..64 {
                let pk = priv_key(mid);
                if let Ok(fh) = g::family_open_raw_async(&kind, &[], true).await
                    && let Ok(h) = g::family_open_slot_raw_async(fh, &kind, 0, &pk).await
                    && let Ok(Some(_)) = g::read_raw_async(h).await
                {
                    res.push(format!(
                        "mid{mid} put={:?}",
                        g::family_put_raw_async(fh, &pk, &bytes).await
                    ));
                }
                if let Ok(fh) = g::family_open_raw_async(&kind, &[0xFD], true).await
                    && g::family_put_raw_async(fh, &pk, &bytes).await.is_ok()
                {
                    res.push(format!("mid{mid} managed_put=ok"));
                }
                let pns = priv_ns(mid);
                if let Ok(fh) = g::family_open_raw_async(&kind, &pns, true).await
                    && g::family_put_raw_async(fh, &[], &bytes).await.is_ok()
                {
                    res.push(format!("pns{mid} put=ok"));
                }
            }
            format!("[{}]", res.join(","))
        }
        IsolationCmd::PublishViaFamilyHandle { kind, bytes } => {
            let r_w = match g::family_open_raw_async(&kind, &[], true).await {
                Ok(fh) => match g::family_open_slot_raw_async(fh, &kind, 0, &[]).await {
                    Ok(h) => format!(
                        "w_publish={:?} w_init={:?}",
                        g::publish_raw_async(h, &bytes).await,
                        g::init_state_raw_async(h, &bytes).await
                    ),
                    Err(e) => format!("w_slot_open={e:?}"),
                },
                Err(e) => format!("w_open={e:?}"),
            };
            let r_ro = match g::family_open_raw_async(&kind, &[], false).await {
                Ok(fh) => match g::family_open_slot_raw_async(fh, &kind, 0, &[]).await {
                    Ok(h) => format!(
                        "ro_publish={:?} ro_init={:?}",
                        g::publish_raw_async(h, &bytes).await,
                        g::init_state_raw_async(h, &bytes).await
                    ),
                    Err(e) => format!("ro_slot_open={e:?}"),
                },
                Err(e) => format!("ro_open={e:?}"),
            };
            format!("{r_w}; {r_ro}")
        }
        IsolationCmd::CallPrivate { kind, bytes } => match g::open_slot_raw_async(&kind, 2, &[], 0).await {
            Ok(h) => format!("tell={:?}", g::tell_raw_async(h, &bytes).await),
            Err(e) => format!("open={e:?}"),
        },
    };
    Reply(out)
}

#[funga_stroma::module("family-iso", export_open = [IsolationCmd])]
fn entry(s: &mut Setup) {
    let go = s.message::<IsolationCmd>(());
    s.actor(on_isolation_cmd, go);
}
