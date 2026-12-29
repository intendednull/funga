//! Where a host is that is known by its name. Looked up anew for each dial, since addresses change, and by the system, which knows `/etc/hosts` and the local network's names.

use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs as _};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_io::Async;
use async_lock::Semaphore;
use futures_lite::future::or;

/// How long one address may take while there is another one to try. A host that has two often answers at one of them only, and the other says nothing at all.
const ONE_ADDRESS: Duration = Duration::from_secs(5);

/// The system's lookup keeps a thread for as long as it likes, also if nobody waits for it any more.
const LOOKUPS: usize = 4;
// outside the runtime: Armillaria owns this process-wide semaphore bounding blocking OS DNS lookup threads
static ROOM: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(LOOKUPS)));

/// Why there is no connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum No {
    /// Nobody knows the name.
    NotFound(String),
    /// None of its addresses answers.
    Unreachable(String),
}

/// The addresses of `host`, which may be one itself, in the order in which the system would try them.
async fn addresses(host: &str, port: u16) -> Result<Vec<SocketAddr>, No> {
    // An IPv6 one may stand in brackets, as in a URL.
    if let Ok(ip) = host.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let room = ROOM.acquire_arc().await;
    let (say, hear) = async_channel::bounded(1);
    let name = host.to_owned();
    let asks = move || {
        let found = (name.as_str(), port)
            .to_socket_addrs()
            .map(Vec::from_iter)
            .map_err(|e| e.to_string());
        drop(room);
        let _ = say.try_send(found);
    };
    std::thread::Builder::new()
        .name("host-lookup".into())
        .spawn(asks)
        .map_err(|e| No::NotFound(format!("the lookup of {host} could not begin: {e}")))?;
    match hear.recv().await {
        Ok(Ok(found)) if !found.is_empty() => Ok(found),
        Ok(Ok(_)) => Err(No::NotFound(format!("{host} has no address"))),
        Ok(Err(why)) => Err(No::NotFound(format!("{host} was not found: {why}"))),
        Err(_) => Err(No::NotFound(format!("the lookup of {host} did not end"))),
    }
}

/// A connection to the first address that answers. Whoever waits has a limit of its own for all of it.
pub(crate) async fn connect(host: &str, port: u16) -> Result<(Async<TcpStream>, SocketAddr), No> {
    first_that_answers(&addresses(host, port).await?).await
}

async fn first_that_answers(all: &[SocketAddr]) -> Result<(Async<TcpStream>, SocketAddr), No> {
    let mut whys = Vec::new();
    for (n, address) in all.iter().enumerate() {
        let is_last = n.saturating_add(1) == all.len();
        let limit = async {
            if is_last {
                return std::future::pending().await;
            }
            let _ = funga_stroma::sleep(ONE_ADDRESS).await;
            Err(std::io::Error::from(std::io::ErrorKind::TimedOut))
        };
        match or(Async::<TcpStream>::connect(*address), limit).await {
            Ok(stream) => return Ok((stream, *address)),
            Err(e) => whys.push(format!("{address}: {e}")),
        }
    }
    Err(No::Unreachable(whys.join("; ")))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    /// The runtime, for its clock.
    fn run<T: Send + 'static>(f: impl Future<Output = T> + Send + 'static) -> T {
        let rt = funga_stroma::Runtime::builder().native_workers(1).build();
        let out = rt.block_on(f).unwrap();
        rt.shutdown();
        out
    }

    #[test]
    fn each_address_is_tried_until_one_answers() {
        let here = TcpListener::bind("127.0.0.1:0").unwrap();
        let open = here.local_addr().unwrap();
        // Bound and let go: nobody listens there.
        let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        assert_eq!(
            run(async move { first_that_answers(&[closed, open]).await.map(|(_, at)| at) }),
            Ok(open)
        );
        let Err(No::Unreachable(why)) =
            run(async move { first_that_answers(&[closed, closed]).await.map(|(_, at)| at) })
        else {
            panic!("connected")
        };
        assert_eq!(why.matches(&closed.to_string()).count(), 2, "{why}");
    }

    #[test]
    fn a_name_is_looked_up_and_an_address_is_not() {
        assert_eq!(run(addresses("192.0.2.7", 1)), Ok(vec!["192.0.2.7:1".parse().unwrap()]));
        for v6 in ["::1", "[::1]"] {
            assert_eq!(run(addresses(v6, 1)), Ok(vec!["[::1]:1".parse().unwrap()]));
        }
        assert!(
            run(addresses("localhost", 1))
                .unwrap()
                .contains(&"127.0.0.1:1".parse().unwrap())
        );
        // By RFC 6761 there is none.
        assert!(
            matches!(run(addresses("no-such-host.invalid", 1)), Err(No::NotFound(why)) if why.contains("no-such-host.invalid"))
        );
    }
}
