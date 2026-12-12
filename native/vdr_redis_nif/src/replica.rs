use bytes::{Buf, BufMut, BytesMut};
use rustler::{Binary, Encoder, Env, LocalPid, NewBinary, Resource, ResourceArc, Term};
use std::cell::RefCell;
use std::panic::{RefUnwindSafe, UnwindSafe};

use crate::atoms;
use crate::rdb::{RDBParser, RawCommand};

/// Represents the state of the replica parser
#[derive(Debug, Clone, Copy, PartialEq)]
enum ReplicaState {
    /// Waiting for RDB bulk string header: $<size>\r\n
    WaitingRdb,
    /// Reading and parsing RDB snapshot
    ReadingRdb,
    /// Streaming commands after RDB completion
    Streaming,
}

/// Internal parser state
struct ParserState {
    buffer: BytesMut,
    state: ReplicaState,
    current_db: u32,
    frame_cursor: usize,
    frame_elements: Vec<Vec<u8>>,

    // RDB transfer state
    rdb_parser: Option<ResourceArc<RDBParser>>,
    rdb_bulk_size: Option<usize>,
    rdb_bytes_read: usize,

    // Flags for special commands encountered during parsing
    ping_received: bool,
    replconf_getack_received: bool,
}

#[derive(Default, rustler::NifMap)]
struct FeedInfo {
    ping: bool,
    replconf_getack: bool,
    snapshot_commands: usize,
    stream_bytes: usize,
    current_db: u32,
    streaming_started: bool,
}

/// Replica parser resource
pub struct ReplicaParser {
    pid: LocalPid,
    state: RefCell<ParserState>,
}

// SAFETY: ReplicaParser is only accessed by a single Erlang process (checked via pid)
// and will never be used concurrently, so it's safe to implement Send and Sync
unsafe impl Send for ReplicaParser {}
unsafe impl Sync for ReplicaParser {}
impl RefUnwindSafe for ReplicaParser {}
impl UnwindSafe for ReplicaParser {}

#[rustler::resource_impl(register = false)]
impl Resource for ReplicaParser {}

impl ReplicaParser {
    fn new(pid: LocalPid, skip_rdb: bool, current_db: u32) -> Self {
        ReplicaParser {
            pid,
            state: RefCell::new(ParserState {
                buffer: BytesMut::new(),
                state: if skip_rdb {
                    ReplicaState::Streaming
                } else {
                    ReplicaState::WaitingRdb
                },
                current_db,
                frame_cursor: 0,
                frame_elements: Vec::new(),
                rdb_parser: None,
                rdb_bulk_size: None,
                rdb_bytes_read: 0,
                ping_received: false,
                replconf_getack_received: false,
            }),
        }
    }

    fn feed_data(&self, data: &[u8]) -> Result<(Vec<RawCommand>, FeedInfo), String> {
        let mut state = self.state.borrow_mut();

        // Reset flags at the start of each feed_data call
        state.ping_received = false;
        state.replconf_getack_received = false;

        // Append data to buffer
        state.buffer.put_slice(data);

        // Parse and collect commands
        let mut commands = Vec::new();

        let mut info = FeedInfo::default();
        loop {
            let before = state.state;
            let available = state.buffer.len();
            let parsed = state.parse_next(self.pid)?;
            if before == ReplicaState::Streaming {
                info.stream_bytes += available - state.buffer.len();
            } else if state.state == ReplicaState::Streaming {
                info.streaming_started = true;
            }
            match parsed {
                Some(mut batch) => {
                    if before != ReplicaState::Streaming {
                        info.snapshot_commands += batch.len();
                    }
                    commands.append(&mut batch);
                }
                None => break,
            }
        }
        info.ping = state.ping_received;
        info.replconf_getack = state.replconf_getack_received;
        info.current_db = state.current_db;
        Ok((commands, info))
    }
}

impl ParserState {
    fn parse_next(&mut self, pid: LocalPid) -> Result<Option<Vec<RawCommand>>, String> {
        match self.state {
            ReplicaState::WaitingRdb => self.parse_rdb_header(pid),
            ReplicaState::ReadingRdb => self.stream_rdb_data(),
            ReplicaState::Streaming => self.parse_command(),
        }
    }

    /// Parse RDB bulk string header: $<size>\r\n
    fn parse_rdb_header(&mut self, pid: LocalPid) -> Result<Option<Vec<RawCommand>>, String> {
        // Skip any leading newlines and carriage returns (Redis sends \n while waiting for RDB)
        while !self.buffer.is_empty() && (self.buffer[0] == b'\n' || self.buffer[0] == b'\r') {
            self.buffer.advance(1);
        }

        if self.buffer.is_empty() {
            return Ok(None);
        }

        // Look for $<size>\r\n
        if self.buffer[0] != b'$' {
            return Err("expected_bulk_string_header".to_string());
        }

        // Find \r\n
        let buf_slice = self.buffer.as_ref();
        if let Some(pos) = find_crlf(buf_slice) {
            // Parse size
            let size_str = std::str::from_utf8(&buf_slice[1..pos]).map_err(|_| "invalid_size")?;
            let size = size_str.parse::<usize>().map_err(|_| "invalid_size")?;

            // Consume header
            self.buffer.advance(pos + 2);

            // Create RDB parser
            let rdb_parser = ResourceArc::new(RDBParser::new(pid));

            self.rdb_parser = Some(rdb_parser);
            self.rdb_bulk_size = Some(size);
            self.rdb_bytes_read = 0;
            self.state = ReplicaState::ReadingRdb;

            // Continue parsing
            self.parse_next(pid)
        } else {
            Ok(None) // Need more data
        }
    }

    /// Stream data to RDB parser
    fn stream_rdb_data(&mut self) -> Result<Option<Vec<RawCommand>>, String> {
        let rdb_size = self.rdb_bulk_size.ok_or("no_rdb_size")?;
        let bytes_remaining = rdb_size - self.rdb_bytes_read;

        if bytes_remaining == 0 {
            return Err("rdb_already_complete".to_string());
        }

        let bytes_available = self.buffer.len();
        if bytes_available == 0 {
            return Ok(None); // Need more data
        }

        let bytes_to_feed = bytes_available.min(bytes_remaining);
        let chunk = self.buffer.split_to(bytes_to_feed);
        self.rdb_bytes_read += bytes_to_feed;

        // Feed to RDB parser
        let rdb_parser = self.rdb_parser.as_ref().ok_or("no_rdb_parser")?;

        let commands = rdb_parser.feed_data(&chunk)?;
        if self.rdb_bytes_read == rdb_size {
            // The primary always sends SELECT before the first command after a
            // full resync, so the snapshot's repl-stream-db field is not needed.
            rdb_parser.finish_snapshot()?;
            self.rdb_parser = None;
            self.rdb_bulk_size = None;
            self.rdb_bytes_read = 0;
            self.state = ReplicaState::Streaming;
        }
        Ok(Some(commands))
    }

    /// Parse RESP array command: *<count>\r\n$<len>\r\n<data>\r\n...
    fn parse_command(&mut self) -> Result<Option<Vec<RawCommand>>, String> {
        // Skip any leading newlines and carriage returns
        while !self.buffer.is_empty() && (self.buffer[0] == b'\n' || self.buffer[0] == b'\r') {
            self.buffer.advance(1);
        }

        if self.buffer.is_empty() {
            return Ok(None);
        }

        // Parse array header
        if self.buffer[0] != b'*' {
            return Err("expected_array".to_string());
        }

        // Find first \r\n
        let buf_slice = self.buffer.as_ref();
        let count_end = match find_crlf(buf_slice) {
            Some(pos) => pos,
            None => return Ok(None), // Need more data
        };

        let count_str =
            std::str::from_utf8(&buf_slice[1..count_end]).map_err(|_| "invalid_count")?;
        let count = count_str.parse::<usize>().map_err(|_| "invalid_count")?;

        // Try to parse all elements
        let mut cursor = self.frame_cursor.max(count_end + 2);
        while self.frame_elements.len() < count {
            if cursor >= buf_slice.len() {
                return Ok(None); // Need more data
            }

            if buf_slice[cursor] != b'$' {
                return Err("expected_bulk_string".to_string());
            }

            // Find next \r\n for bulk string length
            let len_start = cursor + 1;
            let len_end = match find_crlf(&buf_slice[len_start..]) {
                Some(pos) => len_start + pos,
                None => return Ok(None), // Need more data
            };

            let len_str = std::str::from_utf8(&buf_slice[len_start..len_end])
                .map_err(|_| "invalid_length")?;
            let len = len_str.parse::<usize>().map_err(|_| "invalid_length")?;

            // Read bulk string data
            let data_start = len_end + 2;
            let data_end = data_start.checked_add(len).ok_or("invalid_length")?;
            let next = data_end.checked_add(2).ok_or("invalid_length")?;
            if next > buf_slice.len() {
                return Ok(None); // Need more data
            }
            if &buf_slice[data_end..next] != b"\r\n" {
                return Err("invalid_bulk_terminator".into());
            }
            self.frame_elements
                .push(buf_slice[data_start..data_end].to_vec());
            cursor = next;
            self.frame_cursor = cursor;
        }

        let mut elements = std::mem::take(&mut self.frame_elements).into_iter();
        let name = elements.next().ok_or("empty_command")?;
        self.frame_cursor = 0;
        let result = match name.as_slice() {
            n if n.eq_ignore_ascii_case(b"SELECT") => {
                let [db] = elements.as_slice() else {
                    return Err("invalid_select".into());
                };
                self.current_db = std::str::from_utf8(db)
                    .ok()
                    .and_then(|db| db.parse().ok())
                    .ok_or("invalid_select")?;
                // Don't emit SELECT commands
                Ok(Some(Vec::new()))
            }
            n if n.eq_ignore_ascii_case(b"PING") => {
                // Set ping flag but don't emit command
                self.ping_received = true;
                Ok(Some(Vec::new()))
            }
            n if n.eq_ignore_ascii_case(b"REPLCONF") => {
                // Check if this is REPLCONF GETACK
                if matches!(elements.as_slice(), [sub, ..] if sub.eq_ignore_ascii_case(b"GETACK")) {
                    self.replconf_getack_received = true;
                }
                // Don't emit REPLCONF commands
                Ok(Some(Vec::new()))
            }
            _ => {
                // Convert to RawCommand
                let cmd = RawCommand {
                    db: self.current_db,
                    name,
                    args: elements.collect(),
                };
                Ok(Some(vec![cmd]))
            }
        };
        self.buffer.advance(cursor);
        result
    }
}

// Helper functions

fn find_crlf(data: &[u8]) -> Option<usize> {
    data.windows(2).position(|w| w == b"\r\n")
}

// NIFs

/// Create a new replica parser
///
/// Arguments:
/// - skip_rdb: if true, starts in streaming mode without expecting RDB
///
/// Returns a resource arc to the parser
#[rustler::nif(name = "do_replica_create")]
fn create_parser(env: Env, skip_rdb: bool, current_db: u32) -> ResourceArc<ReplicaParser> {
    ResourceArc::new(ReplicaParser::new(env.pid(), skip_rdb, current_db))
}

/// Feed data to the replica parser
///
/// Returns:
/// - {:ok, commands, parser, %{ping: boolean}} on success
/// - {:error, reason} on error
///
/// Commands are tuples: {db, name, [args...]}
#[rustler::nif(name = "replica_data", schedule = "DirtyCpu")]
fn feed_data<'a>(env: Env<'a>, parser: ResourceArc<ReplicaParser>, data: Binary) -> Term<'a> {
    // Verify parser ownership
    if parser.pid != env.pid() {
        return (atoms::error(), "parser_not_owned".to_string()).encode(env);
    }

    match parser.feed_data(data.as_slice()) {
        Ok((commands, flags)) => {
            // Convert RawCommand to Elixir terms: {db, name, [args...]}
            let result: Vec<Term<'a>> = commands
                .iter()
                .map(|cmd| {
                    // Create binary for command name
                    let mut name_bin = NewBinary::new(env, cmd.name.len());
                    name_bin.as_mut_slice().copy_from_slice(&cmd.name);
                    let name_binary: Binary = name_bin.into();

                    // Create binaries for all args
                    let args: Vec<Binary> = cmd
                        .args
                        .iter()
                        .map(|arg| {
                            let mut arg_bin = NewBinary::new(env, arg.len());
                            arg_bin.as_mut_slice().copy_from_slice(arg);
                            arg_bin.into()
                        })
                        .collect();

                    (cmd.db, name_binary, args).encode(env)
                })
                .collect();

            // Return {:ok, commands, parser, %{ping: boolean, replconf_getack: boolean}}
            (atoms::ok(), result, parser, flags).encode(env)
        }
        Err(e) => (atoms::error(), e).encode(env),
    }
}

/// Get the current parser state
/// Returns :waiting_rdb, :reading_rdb, or :streaming
#[rustler::nif(name = "replica_state")]
fn replica_state<'a>(env: Env<'a>, parser: ResourceArc<ReplicaParser>) -> Term<'a> {
    if parser.pid != env.pid() {
        return (atoms::error(), "parser_not_owned").encode(env);
    }
    let state = parser.state.borrow().state;
    match state {
        ReplicaState::WaitingRdb => atoms::waiting_rdb().encode(env),
        ReplicaState::ReadingRdb => atoms::reading_rdb().encode(env),
        ReplicaState::Streaming => atoms::streaming().encode(env),
    }
}

/// Load the replica module and register resources
pub fn load(env: Env) -> bool {
    env.register::<ReplicaParser>().is_ok()
}
