//! Test disks: a simulated page cache that loses what was not synced at an injected crash, and a
//! wrapper over the real disk that records every path touched.
// Not every test file uses all of it.
#![allow(dead_code)]

pub mod following;

use funga_trametes::{Disk, LockGuard, StdDisk};
use std::collections::BTreeMap;
use std::io::{Error, ErrorKind};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Node {
    File(usize),
    Dir,
}

#[derive(Debug, Clone, Default)]
struct Inode {
    /// What a machine crash keeps.
    durable: Vec<u8>,
    /// What the process sees (the page cache).
    data: Vec<u8>,
}

#[derive(Debug, Clone, Default)]
struct State {
    inodes: Vec<Inode>,
    /// Each directory's entries as the process sees them, and as a machine crash keeps them.
    live: BTreeMap<PathBuf, BTreeMap<String, Node>>,
    durable: BTreeMap<PathBuf, BTreeMap<String, Node>>,
    ops: u64,
    crash_at: Option<u64>,
    crashed: bool,
    /// Operation number that fails once, with no crash (an fsync that errors and then works).
    fail_at: Option<u64>,
    syncs: u64,
}

/// What survives a crash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    /// A machine crash: only what was synced.
    Machine,
    /// A machine crash in which each file kept `n` bytes of what was written past its synced
    /// content (a torn write), and directory entries were lost unless synced.
    Torn(usize),
    /// A process kill: the page cache survives, so the next life sees everything written, but
    /// nothing becomes durable by it: a machine crash later still drops what was never synced,
    /// including what the previous life wrote.
    Process,
}

#[derive(Clone, Default)]
pub struct SimDisk(Arc<Mutex<State>>);

/// The path without a drive: `/h` is absolute here, and Windows makes `D:\h` of it.
fn driveless(path: &Path) -> PathBuf {
    path.components()
        .filter(|c| !matches!(c, Component::Prefix(_)))
        .collect()
}

fn split(path: &Path) -> (PathBuf, String) {
    let path = driveless(path);
    (
        path.parent().unwrap_or(Path::new("/")).to_path_buf(),
        path.file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
    )
}

fn crashed() -> Error {
    Error::other("simulated crash")
}

impl SimDisk {
    pub fn new() -> Self {
        let mut st = State::default();
        st.live.insert(PathBuf::from("/"), BTreeMap::new());
        st.durable.insert(PathBuf::from("/"), BTreeMap::new());
        SimDisk(Arc::new(Mutex::new(st)))
    }

    /// Operation `n` (counted from 1) fails part-way, and every later one fails.
    pub fn crash_at(&self, n: u64) {
        self.0.lock().unwrap().crash_at = Some(n);
    }

    /// Operation `n` fails once, and the disk carries on working.
    pub fn fail_at(&self, n: u64) {
        self.0.lock().unwrap().fail_at = Some(n);
    }

    pub fn crashed(&self) -> bool {
        self.0.lock().unwrap().crashed
    }

    pub fn ops(&self) -> u64 {
        self.0.lock().unwrap().ops
    }

    pub fn syncs(&self) -> u64 {
        self.0.lock().unwrap().syncs
    }

    /// The disk as the next life finds it after `crash`.
    ///
    /// Not modelled: writeback page by page (a file keeps whole-or-prefix of its unsynced bytes),
    /// and an fsync that fails.
    pub fn after(&self, crash: Crash) -> SimDisk {
        let st = self.0.lock().unwrap();
        if crash == Crash::Process {
            let mut same = st.clone();
            (same.ops, same.crash_at, same.crashed, same.fail_at) = (0, None, false, None);
            return SimDisk(Arc::new(Mutex::new(same)));
        }
        let mut out = State {
            inodes: st.inodes.clone(),
            ..State::default()
        };
        let dirs = &st.durable;
        // Keep the directories reachable from the root through the surviving entries.
        let mut stack = vec![PathBuf::from("/")];
        while let Some(d) = stack.pop() {
            let entries = dirs.get(&d).cloned().unwrap_or_default();
            for (name, node) in &entries {
                if *node == Node::Dir {
                    stack.push(d.join(name));
                }
            }
            out.live.insert(d.clone(), entries.clone());
            out.durable.insert(d, entries);
        }
        for inode in &mut out.inodes {
            let kept = match crash {
                Crash::Process | Crash::Machine => inode.durable.clone(),
                Crash::Torn(n) => {
                    if inode.data.starts_with(&inode.durable) {
                        let end = (inode.durable.len() + n).min(inode.data.len());
                        inode.data[..end].to_vec()
                    } else {
                        inode.durable.clone()
                    }
                }
            };
            *inode = Inode {
                durable: kept.clone(),
                data: kept,
            };
        }
        SimDisk(Arc::new(Mutex::new(out)))
    }

    /// Counts an operation; at the crash point, `partial` runs (a torn write) and the call fails.
    fn op<T>(
        &self,
        f: impl FnOnce(&mut State) -> std::io::Result<T>,
        partial: impl FnOnce(&mut State),
    ) -> std::io::Result<T> {
        let mut st = self.0.lock().unwrap();
        if st.crashed {
            return Err(crashed());
        }
        st.ops += 1;
        if st.fail_at == Some(st.ops) {
            return Err(Error::other("simulated failure"));
        }
        if st.crash_at == Some(st.ops) {
            st.crashed = true;
            partial(&mut st);
            return Err(crashed());
        }
        f(&mut st)
    }

    /// A file's bytes as the process sees them (for tests that plant damage).
    pub fn file(&self, path: &Path) -> Option<Vec<u8>> {
        let st = self.0.lock().unwrap();
        let (dir, name) = split(path);
        match st.live.get(&dir)?.get(&name)? {
            Node::File(i) => Some(st.inodes[*i].data.clone()),
            Node::Dir => None,
        }
    }

    /// Replaces a file's bytes, durably (planting a fixture or damage).
    pub fn plant(&self, path: &Path, bytes: &[u8]) {
        let mut st = self.0.lock().unwrap();
        let mut d = PathBuf::from("/");
        for c in driveless(path).parent().unwrap().components().skip(1) {
            let name = c.as_os_str().to_string_lossy().into_owned();
            let child = d.join(&name);
            st.live.get_mut(&d).unwrap().insert(name.clone(), Node::Dir);
            st.durable.get_mut(&d).unwrap().insert(name, Node::Dir);
            st.live.entry(child.clone()).or_default();
            st.durable.entry(child.clone()).or_default();
            d = child;
        }
        let (dir, name) = split(path);
        let i = st.inodes.len();
        st.inodes.push(Inode {
            durable: bytes.to_vec(),
            data: bytes.to_vec(),
        });
        st.live.get_mut(&dir).unwrap().insert(name.clone(), Node::File(i));
        st.durable.get_mut(&dir).unwrap().insert(name, Node::File(i));
    }
}

fn lookup(st: &State, path: &Path) -> std::io::Result<usize> {
    let (dir, name) = split(path);
    match st.live.get(&dir).and_then(|d| d.get(&name)) {
        Some(Node::File(i)) => Ok(*i),
        Some(Node::Dir) => Err(Error::new(ErrorKind::IsADirectory, "a directory")),
        None => Err(Error::new(ErrorKind::NotFound, format!("{} not found", path.display()))),
    }
}

fn create(st: &mut State, path: &Path) -> std::io::Result<usize> {
    if let Ok(i) = lookup(st, path) {
        return Ok(i);
    }
    let (dir, name) = split(path);
    let entries = st
        .live
        .get_mut(&dir)
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "no parent"))?;
    let i = st.inodes.len();
    entries.insert(name, Node::File(i));
    st.inodes.push(Inode::default());
    Ok(i)
}

impl Disk for SimDisk {
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        self.op(|st| Ok(st.inodes[lookup(st, path)?].data.clone()), |_| {})
    }

    fn read_at(&self, path: &Path, offset: u64, len: u64) -> std::io::Result<Vec<u8>> {
        self.op(
            |st| {
                let d = &st.inodes[lookup(st, path)?].data;
                let start = (offset as usize).min(d.len());
                let end = start.saturating_add(len as usize).min(d.len());
                Ok(d[start..end].to_vec())
            },
            |_| {},
        )
    }

    fn len(&self, path: &Path) -> std::io::Result<u64> {
        self.op(|st| Ok(st.inodes[lookup(st, path)?].data.len() as u64), |_| {})
    }

    fn append(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        self.op(
            |st| {
                let i = create(st, path)?;
                st.inodes[i].data.extend_from_slice(bytes);
                Ok(())
            },
            |st| {
                if let Ok(i) = create(st, path) {
                    st.inodes[i].data.extend_from_slice(&bytes[..bytes.len() / 2]);
                }
            },
        )
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        self.op(
            |st| {
                let i = create(st, path)?;
                st.inodes[i].data = bytes.to_vec();
                Ok(())
            },
            |st| {
                if let Ok(i) = create(st, path) {
                    st.inodes[i].data = bytes[..bytes.len() / 2].to_vec();
                }
            },
        )
    }

    fn sync(&self, path: &Path) -> std::io::Result<()> {
        self.op(
            |st| {
                let i = lookup(st, path)?;
                st.inodes[i].durable = st.inodes[i].data.clone();
                st.syncs += 1;
                Ok(())
            },
            |_| {},
        )
    }

    fn truncate(&self, path: &Path, len: u64) -> std::io::Result<()> {
        self.op(
            |st| {
                let i = lookup(st, path)?;
                st.inodes[i].data.truncate(len as usize);
                Ok(())
            },
            |_| {},
        )
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.op(
            |st| {
                let i = lookup(st, from)?;
                let (fd, fname) = split(from);
                let (td, tname) = split(to);
                st.live.get_mut(&fd).unwrap().remove(&fname);
                st.live
                    .get_mut(&td)
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "no parent"))?
                    .insert(tname, Node::File(i));
                Ok(())
            },
            |_| {},
        )
    }

    fn remove(&self, path: &Path) -> std::io::Result<()> {
        self.op(
            |st| {
                lookup(st, path)?;
                let (d, name) = split(path);
                st.live.get_mut(&d).unwrap().remove(&name);
                Ok(())
            },
            |_| {},
        )
    }

    fn remove_dir(&self, path: &Path) -> std::io::Result<()> {
        self.op(
            |st| {
                let path = &driveless(path);
                if st.live.get(path).is_some_and(|e| !e.is_empty()) {
                    return Err(Error::new(ErrorKind::DirectoryNotEmpty, "not empty"));
                }
                let (d, name) = split(path);
                st.live
                    .get_mut(&d)
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "no parent"))?
                    .remove(&name);
                st.live.remove(path);
                Ok(())
            },
            |_| {},
        )
    }

    fn create_dir(&self, path: &Path) -> std::io::Result<bool> {
        self.op(
            |st| {
                let (d, name) = split(path);
                let entries = st
                    .live
                    .get_mut(&d)
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "no parent"))?;
                match entries.get(&name) {
                    Some(Node::Dir) => Ok(false),
                    Some(Node::File(_)) => Err(Error::new(ErrorKind::AlreadyExists, "a file")),
                    None => {
                        entries.insert(name, Node::Dir);
                        st.live.insert(driveless(path), BTreeMap::new());
                        st.durable.entry(driveless(path)).or_default();
                        Ok(true)
                    }
                }
            },
            |_| {},
        )
    }

    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        self.op(
            |st| {
                let path = driveless(path);
                let entries = st
                    .live
                    .get(&path)
                    .cloned()
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "no dir"))?;
                st.durable.insert(path, entries);
                st.syncs += 1;
                Ok(())
            },
            |_| {},
        )
    }

    fn list(&self, dir: &Path) -> std::io::Result<Vec<String>> {
        self.op(
            |st| {
                st.live
                    .get(&driveless(dir))
                    .map(|e| e.keys().cloned().collect())
                    .ok_or_else(|| Error::new(ErrorKind::NotFound, "no dir"))
            },
            |_| {},
        )
    }

    fn try_lock(&self, path: &Path, holder: &str) -> std::io::Result<Result<LockGuard, String>> {
        self.op(
            |st| {
                let i = create(st, path)?;
                st.inodes[i].data = holder.as_bytes().to_vec();
                Ok(Ok(Box::new(()) as LockGuard))
            },
            |_| {},
        )
    }
}

/// The real disk, recording the path of every call.
#[derive(Clone, Default)]
pub struct Counting(pub Arc<Mutex<Vec<(&'static str, PathBuf)>>>);

impl Counting {
    pub fn take(&self) -> Vec<(&'static str, PathBuf)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
    fn note(&self, what: &'static str, p: &Path) {
        self.0.lock().unwrap().push((what, p.to_path_buf()));
    }
}

impl Disk for Counting {
    fn read(&self, p: &Path) -> std::io::Result<Vec<u8>> {
        self.note("read", p);
        StdDisk.read(p)
    }
    fn read_at(&self, p: &Path, o: u64, l: u64) -> std::io::Result<Vec<u8>> {
        self.note("read", p);
        StdDisk.read_at(p, o, l)
    }
    fn len(&self, p: &Path) -> std::io::Result<u64> {
        self.note("len", p);
        StdDisk.len(p)
    }
    fn append(&self, p: &Path, b: &[u8]) -> std::io::Result<()> {
        self.note("append", p);
        StdDisk.append(p, b)
    }
    fn write(&self, p: &Path, b: &[u8]) -> std::io::Result<()> {
        self.note("write", p);
        StdDisk.write(p, b)
    }
    fn sync(&self, p: &Path) -> std::io::Result<()> {
        self.note("sync", p);
        StdDisk.sync(p)
    }
    fn truncate(&self, p: &Path, l: u64) -> std::io::Result<()> {
        self.note("truncate", p);
        StdDisk.truncate(p, l)
    }
    fn rename(&self, f: &Path, t: &Path) -> std::io::Result<()> {
        self.note("rename", f);
        StdDisk.rename(f, t)
    }
    fn remove(&self, p: &Path) -> std::io::Result<()> {
        self.note("remove", p);
        StdDisk.remove(p)
    }
    fn remove_dir(&self, p: &Path) -> std::io::Result<()> {
        self.note("remove_dir", p);
        StdDisk.remove_dir(p)
    }
    fn create_dir(&self, p: &Path) -> std::io::Result<bool> {
        self.note("create_dir", p);
        StdDisk.create_dir(p)
    }
    fn sync_dir(&self, p: &Path) -> std::io::Result<()> {
        self.note("sync_dir", p);
        StdDisk.sync_dir(p)
    }
    fn list(&self, p: &Path) -> std::io::Result<Vec<String>> {
        self.note("list", p);
        StdDisk.list(p)
    }
    fn try_lock(&self, p: &Path, h: &str) -> std::io::Result<Result<LockGuard, String>> {
        self.note("lock", p);
        StdDisk.try_lock(p, h)
    }
}

pub fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("funga-trametes-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(s: &str) -> Vec<u8> {
    let s: String = s.split_whitespace().collect();
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}
