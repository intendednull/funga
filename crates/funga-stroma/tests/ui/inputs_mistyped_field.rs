use funga_stroma::{Dep, Inputs, Key, Plugin, Setup, State, Watch};

#[derive(State, Default, Clone)]
struct Temp(i32);

#[derive(State, Default, Clone)]
struct Scale(i32);

#[derive(Inputs)]
struct ReadingInputs {
    temp: Watch<Temp>,
    scale: Dep<Scale>,
}

fn on_reading(_inp: ReadingInputs) {}

struct Bad;
impl Plugin for Bad {
    type Face = ();
    fn build(self, key: Key, s: &mut Setup) -> Result<(), funga_stroma::SetupError> {
        let temp = s.state::<Temp>(&key);
        // Must fail to compile: `scale` expects `Read<Scale>`, not `Read<Temp>`.
        s.actor(
            on_reading,
            ReadingInputsWiring {
                temp: temp.read_only(),
                scale: temp.read_only(),
            },
        );
        Ok(())
    }
}

fn main() {}
