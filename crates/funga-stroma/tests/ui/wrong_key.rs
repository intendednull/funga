use funga_stroma::{Key, Plugin, Setup, State};

#[derive(Debug, Clone, PartialEq, Eq, Hash, funga_stroma::Key)]
struct UserId(u64);

#[derive(Debug, Clone, PartialEq, Eq, Hash, funga_stroma::Key)]
struct OrderId(u64);

#[derive(State, Default, Clone)]
#[state(key = OrderId)]
struct OrderStatus(String);

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, _key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let uid = UserId(7);
        // Must fail to compile: OrderStatus expects OrderId, not UserId.
        let _ = s.state::<OrderStatus>(uid);
        Ok(())
    }
}

fn main() {}
