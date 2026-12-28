//! Function-style API exercised on the stepped test runtime and the native scheduler.
use funga_stroma_core::func::*;
use funga_stroma_core::rt_test::test_rt;
use funga_stroma_core::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, PartialEq)]
pub struct Temp(pub i64);
#[derive(Debug, Clone, PartialEq)]
pub struct Target(pub i64);
#[derive(Debug, Clone, PartialEq)]
pub struct Heat(pub i64);
#[derive(Debug, Clone)]
pub struct Click(pub u32);
#[derive(Debug)]
pub struct GetTotal;
#[derive(Debug)]
pub struct Add(pub i64);
kind!(state Temp, "t/Temp@1", key = u32);
kind!(state Target, "t/Target@1", key = u32);
kind!(state Heat, "t/Heat@1", key = u32);
kind!(event Click, "t/Click@1", key = ());
kind!(request GetTotal, "t/GetTotal@1", key = (), reply = i64);
kind!(request Add, "t/Add@1", key = (), reply = i64);

fn heat(t: In<Temp>, target: Dep<Target>, mut smooth: Local<i64>) -> Heat {
    *smooth = (*smooth + (target.0 - t.0)) / 2;
    Heat(*smooth)
}

fn count_clicks(c: In<Click>, mut n: Local<u64>, total: Out<Heat>) {
    *n += 1 + c.missed;
    total.publish(Heat(*n as i64));
}

fn get_total(_q: In<GetTotal>, h: Dep<Heat>) -> i64 {
    h.0
}

async fn add_slow(a: In<Add>, mut acc: Local<'_, i64>) -> i64 {
    *acc += a.0;
    funga_stroma_core::seam::yield_now().await; // private state borrowed across a wait
    *acc += 0;
    *acc
}

#[test]
fn sync_state_dep_local_return() {
    let (rt, mut ex) = test_rt(1);
    let sys = System::new(rt.clone());
    let temp = sys.state::<Temp>(1);
    let target = sys.state::<Target>(1);
    let heat_out = sys.state::<Heat>(1);
    sys.actor("heat")
        .spawn_to(heat, (temp.clone(), target.clone(), local(0i64)), heat_out.clone())
        .unwrap();
    let producer = sys.produce_state(&temp, 999).unwrap();
    let tp = sys.produce_state(&target, 998).unwrap();
    tp.publish(Target(20));
    producer.publish(Temp(10));
    ex.run_until_idle(10_000);
    assert_eq!(heat_out.read(|h| h.clone()).unwrap(), Some(Heat(5)));
    assert_eq!(heat_out.status(), Status::Ready);
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

#[test]
fn request_event_out_and_async_local() {
    let (rt, mut ex) = test_rt(7);
    let sys = System::new(rt.clone());
    let clicks = sys.event::<Click>(());
    let heat_slot = sys.state::<Heat>(0);
    sys.actor("clicks")
        .spawn(count_clicks, (clicks.sub(), local(0u64), heat_slot.clone()))
        .unwrap();
    sys.actor("total")
        .spawn(get_total, (sys.request::<GetTotal>(()), heat_slot.clone()))
        .unwrap();
    sys.actor("add")
        .spawn_async(add_slow, (sys.request::<Add>(()), local(0i64)))
        .unwrap();
    let ev = sys.produce_event(&clicks, 1).unwrap();
    ex.run_until_idle(1000);
    for i in 0..3 {
        ev.emit(Click(i));
    }
    ex.run_until_idle(10_000);
    let q = sys.request::<GetTotal>(());
    let r = ex.block_on(&rt, async move { q.ask(GetTotal, None).await });
    assert_eq!(r, Some(Ok(3)));
    let a = sys.request::<Add>(());
    let r = ex.block_on(&rt, async move {
        let x = a.ask(Add(2), None).await;
        let y = a.ask(Add(3), None).await;
        (x, y)
    });
    assert_eq!(r, Some((Ok(2), Ok(5))));
    assert!(sys.check_invariants().is_empty(), "{:?}", sys.check_invariants());
}

#[test]
fn async_on_own_scheduler() {
    let sched = funga_stroma_core::sched::Sched::new(funga_stroma_core::sched::SchedCfg {
        native: 2,
        module: 0,
        main: false,
        ..Default::default()
    });
    let sys = System::new(sched.rt());
    sys.actor("add")
        .spawn_async(add_slow, (sys.request::<Add>(()), local(0i64)))
        .unwrap();
    #[derive(Debug)]
    struct Mul(i64);
    kind!(request Mul, "t/Mul@1", key = (), reply = i64);
    sys.actor("mul")
        .spawn_async(
            async |m: In<Mul>, mut acc: Local<'_, i64>| {
                *acc += m.0;
                funga_stroma_core::seam::yield_now().await;
                *acc * 10
            },
            (sys.request::<Mul>(()), local(0i64)),
        )
        .unwrap();
    let a = sys.request::<Add>(());
    let m = sys.request::<Mul>(());
    let (x, y) = funga_stroma_core::seam::block_on(async move {
        let mut last = 0;
        for i in 1..=100 {
            last = a.ask(Add(i), None).await.unwrap();
        }
        let y = m.ask(Mul(4), None).await.unwrap();
        (last, y)
    });
    assert_eq!(x, 5050);
    assert_eq!(y, 40);
    sched.shutdown();
}

#[test]
fn declarations_from_signatures() {
    let (rt, _ex) = test_rt(1);
    let sys = System::new(rt);
    let h = sys
        .actor("heat")
        .spawn_to(
            heat,
            (sys.state::<Temp>(2), sys.state::<Target>(2), local(0i64)),
            sys.state::<Heat>(2),
        )
        .unwrap();
    let j = h.decl[0].to_json();
    assert!(j.contains("\"role\":\"in\",\"kind\":\"t/Temp@1\""), "{j}");
    assert!(j.contains("\"role\":\"dep\",\"kind\":\"t/Target@1\""), "{j}");
    assert!(j.contains("\"output\":{\"kind\":\"t/Heat@1\""), "{j}");
    println!("{j}");
}

#[allow(unused)]
fn _unused() {
    let _ = Arc::new(AtomicU64::new(0)).load(Ordering::Relaxed);
}
