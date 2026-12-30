use super::*;
use crate::{atoms, mutations};

rustler::atoms! { standalone, atomic }

impl Batch<'_> {
    // A failed command must leave earlier commands in the transaction intact.
    pub(super) fn attempt<T>(
        &mut self,
        run: impl FnOnce(&mut Self) -> NifResult<T>,
    ) -> NifResult<T> {
        let generation = self.generation;
        self.writes.set_savepoint();
        let result = run(self);
        if result.is_err() {
            self.writes.rollback_to_savepoint().map_err(io_error)?;
            self.generation = generation;
            self.last_hash = None;
        }
        result
    }
}

// Rustler's Vec decoder assumes a proper list.
pub(super) fn validate_lists(term: Term) -> NifResult<()> {
    for arg in rustler::types::tuple::get_tuple(term)? {
        if arg.is_list() {
            arg.list_length()?;
        }
    }
    Ok(())
}

pub(super) fn command<'a>(
    env: Env<'a>,
    batch: &mut Batch,
    n: u64,
    term: Term<'a>,
    last: &mut Option<(u64, u32)>,
    replies: bool,
) -> NifResult<Term<'a>> {
    validate_lists(term)?;
    if let Ok(cmd) = term.decode::<Command>() {
        if !replies || !matches!(cmd, Command::MoveKey(..)) {
            return apply(env, batch, n, cmd, last, replies);
        }
    }
    *last = None;
    let (op, args) = mutations::decode(term).map_err(|msg| Error::Term(Box::new(msg)))?;
    if !replies && matches!(op.as_str(), "pexpireat" | "persist") {
        return Ok(ok().encode(env));
    }
    writes::execute(env, batch, n, &op, &args, replies)
}

#[rustler::nif(name = "rocks_batch", schedule = "DirtyIo")]
fn batch<'a>(
    env: Env<'a>,
    store: &Store,
    inputs: Vec<(Term<'a>, Term<'a>)>,
    marker: Binary,
    sync: bool,
    mode: Atom,
) -> NifResult<Term<'a>> {
    let guard = store.db.read();
    let db = guard.as_ref().ok_or_else(|| failure(closed()))?;
    let mut options = WriteOptions::default();
    options.set_sync(sync);
    let mut tx = begin(db, &options);
    let replies = mode == standalone();
    let mut failed = false;
    let mut results = Vec::with_capacity(inputs.len());
    for (db, input) in inputs {
        let Ok(n) = db.decode::<u64>() else {
            failed = true;
            results.push((atoms::error(), "invalid database number").encode(env));
            continue;
        };
        if replies && (input.is_binary() || input.is_ref()) {
            results.push(lua::run(env, store, &mut tx, n, input, true)?);
            continue;
        }
        let mut run = |cmd| {
            let reason = match tx.attempt(|tx| command(env, tx, n, cmd, &mut None, replies)) {
                Ok(value) => {
                    return Ok((ok(), if replies { value } else { ().encode(env) }).encode(env))
                }
                Err(Error::BadArg) => "invalid write command or arguments".encode(env),
                Err(Error::Term(reason)) => reason.encode(env),
                Err(e) => return Err(e),
            };
            failed = true;
            Ok((atoms::error(), reason).encode(env))
        };
        results.push(if replies && input.is_list() {
            let list = input
                .into_list_iterator()?
                .map(run)
                .collect::<NifResult<Vec<_>>>()?;
            (ok(), list).encode(env)
        } else {
            run(input)?
        });
    }
    if !(failed && mode == atomic()) {
        finish(store, tx, &marker)?;
    }
    Ok(results.encode(env))
}
