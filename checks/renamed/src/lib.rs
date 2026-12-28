//! Every macro of `funga-stroma`, used by a crate that calls the library `stroma`.

use stroma::{Codec, Dep, Event, Face, In, Inputs, Key, Message, Out, Read, Setup, SetupError, State, To, Watch};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Key)]
pub struct Room(pub String);

#[derive(Debug, Clone, Default, PartialEq, Codec)]
pub enum Mood {
    #[default]
    Calm,
    Loud {
        level: u8,
    },
}

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "renamed/Now@1", key = Room)]
pub struct Now {
    pub mood: Mood,
}

#[derive(Debug, Clone, Default, PartialEq, State)]
#[state(name = "renamed/Level@1", key = ())]
pub struct Level(pub u8);

#[derive(Debug, Clone, Message)]
#[message(name = "renamed/Shout@1", key = ())]
pub struct Shout(pub u8);

#[derive(Debug, Clone, PartialEq, Event)]
#[event(name = "renamed/Heard@1", key = Room)]
pub struct Heard(pub u8);

#[derive(Clone, Face)]
pub struct RoomFace {
    pub level: Read<Level>,
    pub shout: To<Shout>,
}

#[derive(Inputs)]
pub struct Seen {
    now: Watch<Now>,
    before: Dep<Now>,
}

fn on_shout(m: In<Shout>, now: &mut Now) {
    now.mood = Mood::Loud { level: m.value().0 };
}

fn level(seen: Seen) -> Out<Level> {
    let _ = seen.before;
    Out(Level(match seen.now.value().mood {
        Mood::Calm => 0,
        Mood::Loud { level } => level,
    }))
}

/// What the plugin and the module have in common.
pub fn wire(room: &Room, s: &mut Setup) -> RoomFace {
    let now = s.state::<Now>(room.clone());
    let shout = s.message::<Shout>(());
    let out = s.state::<Level>(());
    s.group(now).on(shout, on_shout);
    s.actor_to(
        level,
        SeenWiring {
            now: now.read_only(),
            before: now.read_only(),
        },
        out,
    );
    RoomFace {
        level: out.read_only(),
        shout,
    }
}

#[stroma::module(name = "renamed", version = "1.0.0", clock)]
fn entry(s: &mut Setup) -> Result<(), SetupError> {
    wire(&Room("module".into()), s);
    Ok(())
}
