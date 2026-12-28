//! Watches the first rows of a keyed family that it needs, beside those of one that it can do without.
use funga_stroma::{Face, Key, OptWindow, Out, Plugin, Read, Setup, SetupError, State, Window};

/// Required keyed presence family exported by `"peers"`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Presence@1", key = String)]
pub struct PeerPresence {
    pub online: bool,
}

/// Optional keyed badge family exported by `"tags"`.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "Badge@1", key = String)]
pub struct TagBadge {
    pub label: String,
}

/// Aggregated roster state published by this watcher.
#[derive(Debug, Clone, Default, PartialEq, Eq, State)]
#[state(name = "$module/Roster@1", key = ())]
pub struct RosterView {
    pub online_peers: Vec<String>,
    pub tags: Vec<(String, String)>,
    pub tags_granted: bool,
}

#[derive(Clone, Face)]
pub struct WatchFamilyFace {
    pub roster: Read<RosterView>,
}

fn summarize_roster(peers: Window<PeerPresence>, tags: OptWindow<TagBadge>) -> Out<RosterView> {
    let online_peers = peers
        .iter()
        .filter(|(_, p)| p.online)
        .map(|(id, _)| id.clone())
        .collect();
    let (tags_list, tags_granted) = match tags.as_ref() {
        Some(win) => (win.iter().map(|(k, b)| (k.clone(), b.label.clone())).collect(), true),
        None => (Vec::new(), false),
    };
    Out(RosterView {
        online_peers,
        tags: tags_list,
        tags_granted,
    })
}

pub fn wire_watch_family(s: &mut Setup) -> WatchFamilyFace {
    let peers = s.import_family_from::<PeerPresence>("peers");
    let tags = s.import_optional_family_from::<TagBadge>("tags");
    let roster = s.state::<RosterView>(());
    let peers_win = s.window_head(peers, 256);
    let tags_win = s.window_head(tags, 256);
    s.actor_to(summarize_roster, (peers_win, tags_win), roster);
    WatchFamilyFace {
        roster: roster.read_only(),
    }
}

pub struct WatchFamilyExamplePlugin;

impl Plugin for WatchFamilyExamplePlugin {
    type Face = WatchFamilyFace;

    fn build(self, _key: Key, s: &mut Setup) -> Result<Self::Face, SetupError> {
        Ok(wire_watch_family(s))
    }
}

#[funga_stroma::module(
    name = "watch-family",
    version = "1.0.0",
    exports = [RosterView],
    needs = [
        read("peers", PeerPresence),
        opt_read("tags", TagBadge),
    ],
)]
fn entry(s: &mut Setup) {
    let _ = wire_watch_family(s);
}
