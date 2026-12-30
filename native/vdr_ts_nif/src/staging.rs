use crate::{atoms, lua_result, run_script, standalone, write_commands, TStorage};
use parking_lot::Mutex;
use rustler::{
    env::SavedTerm, types::list::ListIterator, Encoder, Env, LocalPid, OwnedEnv, ResourceArc, Term,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, OnceLock,
};

rustler::atoms! { dirty, full, pending, committer_down, close_store, commit_now, invalid_write_input }

const CAPACITY: usize = 4096;

#[derive(Default)]
pub(crate) struct Staging {
    queue: Mutex<Queue>,
    committed: Arc<AtomicU64>,
    owner: OnceLock<LocalPid>,
    closed: AtomicBool,
}

impl Staging {
    pub fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn idle(&self) -> bool {
        // The last submitted epoch includes batches detached by the committer.
        self.queue
            .try_lock()
            .is_some_and(|q| q.epoch == self.committed.load(Ordering::Acquire))
    }

    pub fn close(&self, env: Env) {
        if let Some(pid) = self.owner.get() {
            let _ = env.send(pid, close_store());
        }
    }
}

#[derive(Default)]
struct Queue {
    epoch: u64,
    weight: usize,
    needs_lua: bool,
    commits: u64,
    commands: u64,
    peak: usize,
    requests: Vec<Request>,
}

struct Request {
    db: u64,
    input: Input,
    ticket: ResourceArc<Ticket>,
}

enum Input {
    Batch(standalone::Batch),
    Term(Option<OwnedEnv>, SavedTerm, Option<bool>),
}

impl Input {
    fn new(input: Term, replica: Option<bool>, weight: usize) -> Self {
        if replica.is_none() {
            if let Some(batch) = standalone::Batch::new(input, weight) {
                return Self::Batch(batch);
            }
        }
        let heap = OwnedEnv::new();
        let value = heap.save(input);
        Self::Term(Some(heap), value, replica)
    }
}

enum Output {
    Batch(standalone::Replies),
    Term(OwnedEnv, SavedTerm),
}

pub(crate) struct Ticket {
    epoch: u64,
    committed: Arc<AtomicU64>,
    result: Mutex<Option<Output>>,
}

#[rustler::resource_impl(register = false)]
impl rustler::Resource for Ticket {}

#[rustler::nif]
fn set_committer(store: &TStorage, pid: LocalPid) -> bool {
    store.staging.owner.set(pid).is_ok()
}

#[rustler::nif(schedule = "DirtyCpu")]
fn begin_close(store: &TStorage) -> Option<LocalPid> {
    let staging = &store.staging;
    let _queue = staging.queue.lock();
    staging.closed.store(true, Ordering::Release);
    staging.owner.get().copied()
}

#[rustler::nif]
fn committed_epoch(store: &TStorage) -> u64 {
    store.staging.committed.load(Ordering::Acquire)
}

#[rustler::nif]
fn try_write<'a>(env: Env<'a>, store: &TStorage, db: u64, input: Term<'a>) -> Term<'a> {
    if store.staging.closed() {
        return (atoms::error(), atoms::closed()).encode(env);
    }
    if !store
        .staging
        .owner
        .get()
        .is_some_and(|pid| pid.is_alive(env))
    {
        return (atoms::error(), committer_down()).encode(env);
    }
    // Take the storage lock first, as commit does. Once admitted, we can
    // release the queue because later submissions cannot commit past us.
    let Some(mut inner) = store.data.try_write() else {
        return atoms::busy().encode(env);
    };
    if store.staging.closed() || !store.staging.idle() {
        return atoms::busy().encode(env);
    }
    standalone::try_run(env, &mut inner, db, input).unwrap_or_else(|| atoms::busy().encode(env))
}

#[rustler::nif]
fn take_commit_stats(store: &TStorage) -> (u64, u64, usize) {
    let mut q = store.staging.queue.lock();
    (
        std::mem::take(&mut q.commits),
        std::mem::take(&mut q.commands),
        std::mem::take(&mut q.peak),
    )
}

#[rustler::nif(name = "memory_completed")]
fn completed(ticket: &Ticket) -> bool {
    ticket.committed.load(Ordering::Acquire) >= ticket.epoch
}

#[rustler::nif(name = "memory_ticket_result")]
fn ticket_result<'a>(env: Env<'a>, ticket: &Ticket) -> Term<'a> {
    if ticket.committed.load(Ordering::Acquire) < ticket.epoch {
        return pending().encode(env);
    }
    let result = ticket.result.lock();
    match result.as_ref().unwrap() {
        Output::Batch(results) => results.encode(env),
        Output::Term(heap, value) => heap.run(|src| value.load(src).in_env(env)),
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn stage_large<'a>(
    env: Env<'a>,
    store: ResourceArc<TStorage>,
    db: u64,
    input: Term<'a>,
    replica: Option<bool>,
) -> Term<'a> {
    enqueue(env, store, db, input, replica, true)
}

#[rustler::nif]
fn stage_small<'a>(
    env: Env<'a>,
    store: ResourceArc<TStorage>,
    db: u64,
    input: Term<'a>,
    replica: Option<bool>,
) -> Term<'a> {
    enqueue(env, store, db, input, replica, false)
}

fn enqueue<'a>(
    env: Env<'a>,
    store: ResourceArc<TStorage>,
    db: u64,
    input: Term<'a>,
    replica: Option<bool>,
    wait: bool,
) -> Term<'a> {
    let staging = &store.staging;
    let owner = staging.owner.get();
    if replica.is_some() != owner.is_none() || owner.is_some_and(|p| !p.is_alive(env)) {
        return (atoms::error(), committer_down()).encode(env);
    }
    let weight = if input.is_list() {
        let Ok(len) = input.list_length() else {
            return (atoms::error(), invalid_write_input()).encode(env);
        };
        len.max(1)
    } else if replica.is_some() {
        return (atoms::error(), invalid_write_input()).encode(env);
    } else {
        1
    };
    let script = !input.is_list() && !input.is_tuple();
    let input = Input::new(input, replica, weight);
    let mut q = if wait {
        staging.queue.lock()
    } else if let Some(q) = staging.queue.try_lock() {
        q
    } else {
        return atoms::busy().encode(env);
    };
    if staging.closed() {
        return (atoms::error(), atoms::closed()).encode(env);
    }
    if q.weight > 0 && q.weight + weight > CAPACITY {
        let epoch = q.epoch;
        drop(q);
        return (full(), owner.copied(), epoch).encode(env);
    }
    let first = q.requests.is_empty();
    q.epoch += 1;
    q.weight += weight;
    q.needs_lua |= script;
    let ticket = ResourceArc::new(Ticket {
        epoch: q.epoch,
        committed: staging.committed.clone(),
        result: Mutex::new(None),
    });
    q.requests.push(Request {
        db,
        input,
        ticket: ticket.clone(),
    });
    let at_capacity = q.weight >= CAPACITY;
    drop(q);
    if let Some(pid) = owner {
        // Notify from the submitting NIF so a producer exit cannot strand a batch.
        if first || at_capacity {
            let tag = if at_capacity { commit_now() } else { dirty() };
            let _ = env.send(pid, (tag, &store, ticket.epoch));
        }
        (atoms::ok(), (*pid, ticket.epoch, ticket)).encode(env)
    } else {
        (atoms::ok(), ticket, at_capacity).encode(env)
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn commit(env: Env, store: &TStorage) -> u64 {
    let staging = &store.staging;
    if staging.owner.get().is_some_and(|pid| *pid != env.pid()) {
        return staging.committed.load(Ordering::Acquire);
    }
    let mut lua = None;
    let (mut inner, epoch, mut batch) = loop {
        let inner = store.data.write();
        let mut q = staging.queue.lock();
        if q.needs_lua && lua.is_none() {
            // Lua readers lock Lua before storage. Leave the batch queued while waiting.
            drop(q);
            drop(inner);
            lua = Some(store.lua.lock().unwrap_or_else(|e| e.into_inner()));
            continue;
        }
        q.commits += 1;
        q.commands += q.weight as u64;
        q.peak = q.peak.max(q.weight);
        q.weight = 0;
        q.needs_lua = false;
        break (inner, q.epoch, std::mem::take(&mut q.requests));
    };
    // Keep ticket and input destructors outside the storage lock.
    for request in &mut batch {
        let db = request.db;
        let result = match &mut request.input {
            Input::Batch(commands) => Output::Batch(commands.run(&mut inner, db)),
            Input::Term(heap, input, replica) => {
                let heap = heap.take().unwrap();
                let result = heap.run(|env| {
                    let cmd = input.load(env);
                    let value = if let Some(fail_closed) = replica {
                        let results = cmd
                            .decode::<ListIterator>()
                            .unwrap()
                            .map(|term| {
                                let result = write_commands::execute(&mut inner, term);
                                if *fail_closed && result.is_err() {
                                    inner.diverged = true;
                                }
                                result
                            })
                            .collect::<Vec<_>>();
                        if results.iter().all(Result::is_ok) {
                            atoms::ok().encode(env)
                        } else {
                            results.encode(env)
                        }
                    } else if cmd.is_list() || cmd.is_tuple() {
                        standalone::run(env, &mut inner, db, cmd)
                    } else {
                        let lua = lua.as_ref().expect("script batch requires Lua");
                        lua_result(env, inner.write_tx(db, lua, |lua| run_script(lua, cmd)))
                    };
                    heap.save(value)
                });
                Output::Term(heap, result)
            }
        };
        *request.ticket.result.lock() = Some(result);
    }
    staging.committed.store(epoch, Ordering::Release);
    drop(inner);
    drop(lua);
    epoch
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_requires_publication_even_after_detachment() {
        let staging = Staging::default();
        let mut queue = staging.queue.lock();
        assert!(!staging.idle());
        queue.epoch = 1;
        drop(queue);
        assert!(!staging.idle());
        staging.committed.store(1, Ordering::Release);
        assert!(staging.idle());
    }
}
