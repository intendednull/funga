use funga_stroma::Runtime;
use job_runner::{Runner, Submit};
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text = std::env::args_os()
        .skip(1)
        .map(|arg| arg.into_string().map_err(|_| "submit the job as UTF-8 text"))
        .collect::<Result<Vec<_>, _>>()?
        .join(" ");
    let rt = Runtime::builder().build();
    let (_handle, jobs) = rt.add(Runner, ())?;
    let words = rt.block_on(jobs.submit.ask_timeout(Submit { id: 1, text }, Duration::from_secs(3)))??;
    let unit = if words == 1 { "word" } else { "words" };
    println!("{words} {unit}");
    Ok(())
}
