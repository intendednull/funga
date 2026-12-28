use renamed::{Level, Room, RoomFace, Shout, wire};
use stroma::{Key, Plugin, Runtime, Setup, SetupError};

struct Kitchen;
impl Plugin for Kitchen {
    type Face = RoomFace;
    fn build(self, _key: Key, s: &mut Setup) -> Result<RoomFace, SetupError> {
        Ok(wire(&Room("kitchen".into()), s))
    }
}

#[test]
fn the_macros_find_the_name() {
    let rt = Runtime::stepped(1);
    let (_kitchen, face) = rt.add(Kitchen, ()).unwrap();
    face.shout.try_send(Shout(3)).unwrap();
    rt.run_until_settled(1_000);
    assert_eq!(face.level.get(), Ok(Some(Level(3))));
}
