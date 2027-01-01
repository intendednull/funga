//! A bounded word-count job and its most recent completion.

use funga_stroma::{
    Face, HandedOn, HandlerErr, In, Key, Message, Plugin, Queue, Read, Reply, Setup, SetupError, State, To,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, State)]
#[state(name = "jobs/Latest@1", key = ())]
pub struct Latest {
    /// The job ID and its word count. Empty until the first completion.
    pub result: Option<(u64, u64)>,
}

#[derive(Clone, Debug, Message)]
#[message(name = "jobs/Submit@1", key = (), reply = u64)]
pub struct Submit {
    pub id: u64,
    pub text: String,
}

#[derive(Clone, Debug, Message)]
#[message(name = "jobs/Finish@1", key = (), reply = u64)]
struct Finish {
    id: u64,
    words: u64,
}

fn count(job: In<Submit>, finish: To<Finish>) -> Result<HandedOn<u64>, HandlerErr> {
    let (job, asker) = job.into_parts();
    let words = job.text.split_whitespace().count() as u64;
    // Only the actor that records the result may answer the caller.
    finish.hand_on(Finish { id: job.id, words }, asker)
}

fn record(done: In<Finish>, latest: &mut Latest) -> Reply<u64> {
    let done = done.into_inner();
    latest.result = Some((done.id, done.words));
    Reply(done.words)
}

#[derive(Clone, Face)]
pub struct Jobs {
    pub submit: To<Submit>,
    pub latest: Read<Latest>,
}

pub struct Runner;

impl Plugin for Runner {
    type Face = Jobs;

    fn build(self, _: Key, s: &mut Setup) -> Result<Jobs, SetupError> {
        let latest = s.state::<Latest>(());
        let finish = s.private_message::<Finish>(());
        s.group(latest).on(finish, record);
        let submit = s.message_with::<Submit>((), Queue { places: 8, bytes: 8192 });
        s.actor(count, (submit, finish));
        Ok(Jobs {
            submit,
            latest: latest.read_only(),
        })
    }
}
