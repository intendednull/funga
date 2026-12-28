use funga_stroma::{In, Key, Message, Plugin, Setup};

#[derive(Message, Clone)]
struct A;
#[derive(Message, Clone)]
struct B;

fn bad_handler(_a: In<A>, _b: In<B>) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let a = s.message::<A>(&key);
        let b = s.message::<B>(&key);
        s.actor(bad_handler, (a, b));
        Ok(())
    }
}

fn main() {}
