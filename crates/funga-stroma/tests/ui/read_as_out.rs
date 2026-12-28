use funga_stroma::{Key, Out, Plugin, Setup, State, Watch};

#[derive(State, Default, Clone)]
struct A(i32);

#[derive(State, Default, Clone)]
struct B(i32);

fn double(a: Watch<A>) -> Out<B> {
    B(a.0 * 2)
}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let a = s.state::<A>(&key);
        let b_read = s.state::<B>(&key).read_only();
        // Must fail to compile: cannot publish to a read-only `Read<B>` handle.
        s.actor_to(double, (a,), b_read);
        Ok(())
    }
}

fn main() {}
