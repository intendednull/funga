use funga_stroma::Message;
use funga_stroma_host::perm::{Dir, Grants, UserOnlyPolicy};
use std::sync::Arc;

#[derive(Clone, Message)]
#[message(name = "RoomSend@1", key = String, reply = ())]
struct RoomSend(String);

fn main() {
    let g = Grants::new(Arc::new(UserOnlyPolicy));
    let wrong_key: u64 = 42;
    // Must fail to compile: `RoomSend::Key` is `String`, not `u64`!
    let _ = g.grant_module_key::<RoomSend>("caller", "crypto", &wrong_key, Dir::Call, None, "test");
}
