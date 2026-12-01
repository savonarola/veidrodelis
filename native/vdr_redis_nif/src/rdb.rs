use bytes::{Buf, BufMut, BytesMut};
use rustler::{Binary, Encoder, Env, LocalPid, NewBinary, Resource, ResourceArc, Term};
use std::cell::RefCell;
use std::panic::{RefUnwindSafe, UnwindSafe};

use crate::atoms;

const RDB_CRC: crc::Crc<u64> = crc::Crc::<u64>::new(&crc::CRC_64_REDIS);

// RDB Opcodes
const RDB_OPCODE_SLOT_INFO: u8 = 244;
const RDB_OPCODE_FUNCTION2: u8 = 245;
const RDB_OPCODE_MODULE_AUX: u8 = 247;
const RDB_OPCODE_IDLE: u8 = 248;
const RDB_OPCODE_FREQ: u8 = 249;
const RDB_OPCODE_AUX: u8 = 250;
const RDB_OPCODE_RESIZEDB: u8 = 251;
const RDB_OPCODE_EXPIRETIME_MS: u8 = 252;
const RDB_OPCODE_EXPIRETIME: u8 = 253;
const RDB_OPCODE_SELECTDB: u8 = 254;
const RDB_OPCODE_EOF: u8 = 255;

// RDB Value Types
// RDB types for modern Redis (>=7.2) and Valkey
// Core data types: strings, lists, sets, sorted sets, hashes
const RDB_TYPE_STRING: u8 = 0;
const RDB_TYPE_LIST: u8 = 1;
const RDB_TYPE_SET: u8 = 2;
const RDB_TYPE_HASH: u8 = 4;
const RDB_TYPE_ZSET_2: u8 = 5;
const RDB_TYPE_MODULE_2: u8 = 7;
const RDB_TYPE_SET_INTSET: u8 = 11;
const RDB_TYPE_STREAM: u8 = 15;
const RDB_TYPE_STREAM_2: u8 = 19;
const RDB_TYPE_STREAM_3: u8 = 21;
const RDB_TYPE_HASH_LISTPACK: u8 = 16;
const RDB_TYPE_ZSET_LISTPACK: u8 = 17;
const RDB_TYPE_LIST_QUICKLIST_2: u8 = 18;
const RDB_TYPE_SET_LISTPACK: u8 = 20;
// Types 22+ diverge between implementations; see check_value_type.
const RDB_TYPE_HASH_2: u8 = 22; // Valkey 9.0+ hash with field-level expiration
const RDB_TYPE_PATH_HASH: u8 = 23; // Valkey 9.2+ path hash
const RDB_TYPE_HASH_METADATA: u8 = 24; // Redis 7.4+ hash with field-level expiration
const RDB_TYPE_HASH_LISTPACK_EX: u8 = 25; // Redis 7.4+ listpack hash with field-level expiration

// Module value opcodes
const RDB_MODULE_OPCODE_EOF: u64 = 0;
const RDB_MODULE_OPCODE_SINT: u64 = 1;
const RDB_MODULE_OPCODE_UINT: u64 = 2;
const RDB_MODULE_OPCODE_FLOAT: u64 = 3;
const RDB_MODULE_OPCODE_DOUBLE: u64 = 4;
const RDB_MODULE_OPCODE_STRING: u64 = 5;

// Size-measuring helpers: advance `$pos` over an encoded item without consuming
// the buffer, returning Ok(None) from the enclosing function if data is missing.
macro_rules! peek_len {
    ($state:expr, $pos:ident) => {{
        let Some((value, bytes)) = $state.peek_length_at($pos)? else {
            return Ok(None);
        };
        $pos += bytes;
        value
    }};
}

macro_rules! peek_str {
    ($state:expr, $pos:ident) => {{
        let Some(size) = $state.calculate_string_size($pos)? else {
            return Ok(None);
        };
        $pos += size;
    }};
}

macro_rules! peek_raw {
    ($state:expr, $pos:ident, $bytes:expr) => {{
        $pos += $bytes;
        if $pos > $state.buffer.len() {
            return Ok(None);
        }
    }};
}

// Encoding types
const RDB_ENC_INT8: u8 = 0;
const RDB_ENC_INT16: u8 = 1;
const RDB_ENC_INT32: u8 = 2;
const RDB_ENC_LZF: u8 = 3;

/// Represents a raw Redis command as parsed from RDB
/// Will be converted to Vdr.Command structs in Elixir
#[derive(Debug, Clone)]
pub(crate) struct RawCommand {
    pub(crate) db: u32,            // Database number
    pub(crate) name: Vec<u8>,      // Command name like "SET", "RPUSH", etc.
    pub(crate) args: Vec<Vec<u8>>, // Command arguments
}

impl RawCommand {
    fn with_args(db: u32, name: &[u8], args: Vec<Vec<u8>>) -> Self {
        RawCommand {
            db,
            name: name.to_vec(),
            args,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ParseState {
    Magic(usize), // Reading magic + version (9 bytes total)
    Opcode,
    ProcessingOpcode(u8),
    ProcessingKey(u8),
    ProcessingValue(u8, usize), // type, key_offset in saved_key
    WaitingChecksum,            // Encountered EOF, waiting for 8-byte checksum
    Finished,
}

struct ParserState {
    buffer: BytesMut,
    parse_state: ParseState,
    current_db: u32,
    stream_db: u32,
    valkey_format: bool,
    has_checksum: bool,
    checksum: crc::Digest<'static, u64>,
    checksum_enabled: bool,
    expire_ms: Option<u64>,
    finished: bool,
    saved_key: Vec<u8>, // Temporary storage for key when parsing value
}

pub struct RDBParser {
    pid: LocalPid,
    state: RefCell<ParserState>,
}

// SAFETY: RDBParser is only accessed by a single Erlang process (checked via pid)
// and will never be used concurrently, so it's safe to implement Send and Sync
unsafe impl Send for RDBParser {}
unsafe impl Sync for RDBParser {}
impl RefUnwindSafe for RDBParser {}
impl UnwindSafe for RDBParser {}

#[rustler::resource_impl(register = false)]
impl Resource for RDBParser {}

impl RDBParser {
    pub(crate) fn new(pid: LocalPid) -> Self {
        RDBParser {
            pid,
            state: RefCell::new(ParserState {
                buffer: BytesMut::new(),
                parse_state: ParseState::Magic(0),
                current_db: 0,
                stream_db: 0,
                valkey_format: false,
                has_checksum: true,
                checksum: RDB_CRC.digest(),
                checksum_enabled: false,
                expire_ms: None,
                finished: false,
                saved_key: Vec::new(),
            }),
        }
    }

    pub(crate) fn finish_snapshot(&self) -> Result<u32, String> {
        let state = self.state.borrow();
        if !state.finished {
            return Err("incomplete_rdb".into());
        }
        Ok(state.stream_db)
    }

    pub(crate) fn feed_data(&self, data: &[u8]) -> Result<Vec<RawCommand>, String> {
        let mut state = self.state.borrow_mut();

        if state.finished {
            return Err("already_finished".to_string());
        }

        // Append data to buffer
        state.buffer.put_slice(data);

        // Parse and collect commands
        let mut commands = Vec::new();

        log::debug!(
            "feed_data, state: {:?}, passed bytes: {:?}",
            state.parse_state,
            data.len()
        );

        loop {
            match state.parse_next()? {
                Some(mut cmds) => {
                    log::debug!(
                        "parse_next is some, state: {:?}, cmds: {:?}",
                        state.parse_state,
                        cmds
                    );
                    commands.append(&mut cmds);
                }
                None => {
                    log::trace!("parse_next is none, state: {:?}", state.parse_state);
                    break;
                }
            }
        }

        log::debug!("feed_data, buf size: {:?}", state.buffer.len());

        if state.finished && !state.buffer.is_empty() {
            return Err("trailing_rdb_data".into());
        }
        state.checksum.update(data);
        // Redis appends the CRC little-endian: the CRC of the complete file
        // (including that trailer) has zero residue. An all-zero trailer
        // explicitly disables checksum verification.
        if state.finished && state.checksum_enabled && state.checksum.clone().finalize() != 0 {
            return Err("invalid_rdb_checksum".into());
        }
        Ok(commands)
    }
}

// Helper function to get RDB type name for debugging
fn rdb_type_name(value_type: u8) -> &'static str {
    match value_type {
        0 => "STRING",
        1 => "LIST",
        4 => "HASH",
        5 => "ZSET_2",
        11 => "SET_INTSET",
        16 => "HASH_LISTPACK",
        17 => "ZSET_LISTPACK",
        18 => "LIST_QUICKLIST_2",
        20 => "SET_LISTPACK",
        22 => "HASH_2",
        _ => "UNKNOWN",
    }
}

impl ParserState {
    fn buffer_advance(&mut self, bytes: usize) {
        self.buffer.advance(bytes);
    }

    fn parse_next(&mut self) -> Result<Option<Vec<RawCommand>>, String> {
        match self.parse_state {
            ParseState::Magic(pos) => self.parse_magic(pos),
            ParseState::Opcode => self.parse_opcode(),
            ParseState::ProcessingOpcode(opcode) => self.process_opcode(opcode),
            ParseState::ProcessingKey(value_type) => self.process_key(value_type),
            ParseState::ProcessingValue(value_type, key_len) => {
                self.parse_value(value_type, key_len)
            }
            ParseState::WaitingChecksum => self.parse_checksum(),
            ParseState::Finished => Ok(None),
        }
    }

    fn parse_magic(&mut self, pos: usize) -> Result<Option<Vec<RawCommand>>, String> {
        let needed = 9 - pos;
        if self.buffer.len() < needed {
            return Ok(None); // Need more data
        }

        let magic_version = &self.buffer[0..9];

        // Check magic: "REDIS" (5 chars + 4-digit version) or "VALKEY" (6 chars + 3-digit version)
        // Both formats are 9 bytes total
        if &magic_version[0..5] == b"REDIS" {
            // Redis format: REDIS0001-0012
            let version_str =
                std::str::from_utf8(&magic_version[5..9]).map_err(|_| "invalid_version")?;
            let version: u32 = version_str.parse().map_err(|_| "invalid_version")?;

            if !(1..=12).contains(&version) {
                return Err("unsupported_version".to_string());
            }
            self.has_checksum = version >= 5;
        } else if &magic_version[0..6] == b"VALKEY" {
            // Valkey format: VALKEY080, etc (3-digit version)
            let version_str =
                std::str::from_utf8(&magic_version[6..9]).map_err(|_| "invalid_version")?;
            let version: u32 = version_str.parse().map_err(|_| "invalid_version")?;

            // Valkey versions start at 080 (forked from Redis 7.2)
            if !(80..=999).contains(&version) {
                return Err("unsupported_version".to_string());
            }
            self.valkey_format = true;
        } else {
            return Err("invalid_magic".to_string());
        }

        self.buffer.advance(9);
        log::debug!("parsed_magic, got to opcode");
        self.parse_state = ParseState::Opcode;

        // Continue parsing
        self.parse_next()
    }

    fn parse_checksum(&mut self) -> Result<Option<Vec<RawCommand>>, String> {
        // After EOF, there must be an 8-byte CRC64 checksum
        if self.buffer.len() < 8 {
            // Need more data for checksum
            return Ok(None);
        }

        self.checksum_enabled = self.buffer.get_u64_le() != 0;
        self.finished = true;
        self.parse_state = ParseState::Finished;
        Ok(None)
    }

    fn parse_opcode(&mut self) -> Result<Option<Vec<RawCommand>>, String> {
        if self.buffer.is_empty() {
            log::trace!("parse_opcode, buffer is empty");
            return Ok(None); // Need more data
        }

        let opcode = self.buffer[0];
        log::debug!("parse_opcode, opcode: {:?}", opcode);
        self.buffer_advance(1);

        match opcode {
            RDB_OPCODE_EOF => {
                if !self.has_checksum {
                    self.finished = true;
                    self.parse_state = ParseState::Finished;
                    return Ok(None);
                }
                // After EOF, there's an 8-byte CRC64 checksum
                self.parse_state = ParseState::WaitingChecksum;
                self.parse_next()
            }
            RDB_OPCODE_SLOT_INFO
            | RDB_OPCODE_FUNCTION2
            | RDB_OPCODE_MODULE_AUX
            | RDB_OPCODE_IDLE
            | RDB_OPCODE_FREQ
            | RDB_OPCODE_SELECTDB
            | RDB_OPCODE_RESIZEDB
            | RDB_OPCODE_AUX
            | RDB_OPCODE_EXPIRETIME
            | RDB_OPCODE_EXPIRETIME_MS => {
                self.parse_state = ParseState::ProcessingOpcode(opcode);
                self.parse_next()
            }
            value_type => {
                self.check_value_type(value_type)?;
                // This is a value type, read the key
                self.parse_state = ParseState::ProcessingKey(value_type);
                self.parse_next()
            }
        }
    }

    fn process_key(&mut self, value_type: u8) -> Result<Option<Vec<RawCommand>>, String> {
        match self.load_string()? {
            Some(key) => {
                self.saved_key = key;
                let key_len = self.saved_key.len();
                self.parse_state = ParseState::ProcessingValue(value_type, key_len);
                self.parse_next()
            }
            None => Ok(None),
        }
    }

    // Redis and Valkey assign different meanings to types 22 and up. Redis
    // 7.4+ writes 24/25 under REDIS magic; Valkey 9+ writes 22/23 under VALKEY
    // magic. Types 22/23 under REDIS magic come from Redis 7.4 release
    // candidates, whose TTL encoding differs.
    fn check_value_type(&self, value_type: u8) -> Result<(), String> {
        let supported = match value_type {
            RDB_TYPE_HASH_2 | RDB_TYPE_PATH_HASH => self.valkey_format,
            RDB_TYPE_HASH_METADATA | RDB_TYPE_HASH_LISTPACK_EX => !self.valkey_format,
            _ => true,
        };
        if supported {
            Ok(())
        } else {
            Err(format!("unknown_rdb_type: {}", value_type))
        }
    }

    // Skip an opcode payload we have no use for, once it is fully buffered.
    fn skip_opcode(&mut self, size: Option<usize>) -> Result<Option<Vec<RawCommand>>, String> {
        let Some(size) = size else {
            return Ok(None);
        };
        self.buffer.advance(size);
        self.parse_state = ParseState::Opcode;
        Ok(Some(Vec::new()))
    }

    fn slot_info_size(&self) -> Result<Option<usize>, String> {
        let mut pos = 0;
        peek_len!(self, pos); // slot id
        peek_len!(self, pos); // slot size
        peek_len!(self, pos); // expires slot size
        Ok(Some(pos))
    }

    // Module values and module AUX data are a module id followed by
    // opcode-tagged items up to an EOF opcode, so they can be skipped without
    // the module. AUX data also carries a UINT-tagged "when" before the items.
    fn module_size(&self, start: usize, aux: bool) -> Result<Option<usize>, String> {
        let mut pos = start;
        peek_len!(self, pos); // module id
        if aux {
            if peek_len!(self, pos) != RDB_MODULE_OPCODE_UINT {
                return Err("invalid_module_aux".into());
            }
            peek_len!(self, pos); // when
        }
        loop {
            match peek_len!(self, pos) {
                RDB_MODULE_OPCODE_EOF => return Ok(Some(pos - start)),
                RDB_MODULE_OPCODE_SINT | RDB_MODULE_OPCODE_UINT => {
                    peek_len!(self, pos);
                }
                RDB_MODULE_OPCODE_FLOAT => peek_raw!(self, pos, 4),
                RDB_MODULE_OPCODE_DOUBLE => peek_raw!(self, pos, 8),
                RDB_MODULE_OPCODE_STRING => peek_str!(self, pos),
                _ => return Err("invalid_module_opcode".into()),
            }
        }
    }

    fn path_hash_size(&self, start: usize) -> Result<Option<usize>, String> {
        let mut pos = start;
        for _ in 0..peek_len!(self, pos) {
            peek_str!(self, pos); // path
            for _ in 0..peek_len!(self, pos) {
                peek_str!(self, pos); // field
                peek_str!(self, pos); // value
            }
        }
        Ok(Some(pos - start))
    }

    fn process_opcode(&mut self, opcode: u8) -> Result<Option<Vec<RawCommand>>, String> {
        match opcode {
            RDB_OPCODE_SLOT_INFO => {
                let size = self.slot_info_size()?;
                self.skip_opcode(size)
            }
            // Function library source; functions are not replicated.
            RDB_OPCODE_FUNCTION2 => {
                let size = self.calculate_string_size(0)?;
                self.skip_opcode(size)
            }
            RDB_OPCODE_MODULE_AUX => {
                let size = self.module_size(0, true)?;
                self.skip_opcode(size)
            }
            RDB_OPCODE_IDLE => {
                if self.load_length()?.is_none() {
                    return Ok(None);
                }
                self.parse_state = ParseState::Opcode;
                Ok(Some(Vec::new()))
            }
            RDB_OPCODE_FREQ => {
                if self.buffer.is_empty() {
                    return Ok(None);
                }
                self.buffer.advance(1);
                self.parse_state = ParseState::Opcode;
                Ok(Some(Vec::new()))
            }
            RDB_OPCODE_SELECTDB => match self.load_length()? {
                Some(db_num) => {
                    self.current_db = u32::try_from(db_num).map_err(|_| "invalid_database")?;
                    self.parse_state = ParseState::Opcode;
                    Ok(Some(Vec::new()))
                }
                None => Ok(None),
            },
            RDB_OPCODE_RESIZEDB => {
                // Peek at both lengths to ensure we have all data
                let (_db_size, db_bytes) = match self.peek_length_at(0)? {
                    Some(v) => v,
                    None => return Ok(None),
                };
                let (_exp_size, _exp_bytes) = match self.peek_length_at(db_bytes)? {
                    Some(v) => v,
                    None => return Ok(None),
                };

                // Now consume both lengths
                let _ = self.load_length()?;
                let _ = self.load_length()?;
                self.parse_state = ParseState::Opcode;
                Ok(Some(Vec::new()))
            }
            RDB_OPCODE_AUX => {
                // Peek at both strings to ensure we have all data
                let key_size = match self.calculate_string_size(0)? {
                    Some(s) => s,
                    None => return Ok(None),
                };
                let val_size = match self.calculate_string_size(key_size)? {
                    Some(s) => s,
                    None => return Ok(None),
                };
                // println!("process_opcode, RDB_OPCODE_AUX, enough data, key_size: {:?}, val_size: {:?}", key_size, val_size);
                if self.buffer.len() < key_size + val_size {
                    return Ok(None);
                }

                // Now consume both strings
                let key = self.load_string()?;
                let value = self.load_string()?;
                if key.as_deref() == Some(b"repl-stream-db".as_slice())
                    && value.as_deref() != Some(b"-1".as_slice())
                {
                    self.stream_db = value
                        .as_deref()
                        .and_then(|v| std::str::from_utf8(v).ok())
                        .and_then(|v| v.parse().ok())
                        .ok_or("invalid_stream_db")?;
                }
                self.parse_state = ParseState::Opcode;
                Ok(Some(Vec::new()))
            }
            RDB_OPCODE_EXPIRETIME => {
                if self.buffer.len() < 4 {
                    return Ok(None);
                }
                let expire_sec = self.buffer.get_u32_le();
                self.expire_ms = Some(expire_sec as u64 * 1000);
                self.parse_state = ParseState::Opcode;
                Ok(Some(Vec::new()))
            }
            RDB_OPCODE_EXPIRETIME_MS => {
                if self.buffer.len() < 8 {
                    return Ok(None);
                }
                let expire_ms = self.buffer.get_u64_le();
                self.expire_ms = Some(expire_ms);
                self.parse_state = ParseState::Opcode;
                Ok(Some(Vec::new()))
            }
            _ => Err("unknown_opcode".to_string()),
        }
    }

    fn parse_value(
        &mut self,
        value_type: u8,
        _key_len: usize,
    ) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "parse_value: value_type={} (RDB_TYPE_{}), key={:?}",
            value_type,
            rdb_type_name(value_type),
            String::from_utf8_lossy(&self.saved_key)
        );

        // Calculate how much data we need for this entire value
        // If we don't have it all, wait for more data to avoid partial consumption
        let total_size = match self.calculate_value_size(value_type, 0)? {
            Some(size) => size,
            None => return Ok(None),
        };

        if self.buffer.len() < total_size {
            log::trace!(
                "parse_value: waiting for more data, need {} bytes, have {}",
                total_size,
                self.buffer.len()
            );
            return Ok(None); // Wait for complete value data
        }

        if matches!(
            value_type,
            RDB_TYPE_STREAM
                | RDB_TYPE_STREAM_2
                | RDB_TYPE_STREAM_3
                | RDB_TYPE_MODULE_2
                | RDB_TYPE_PATH_HASH
        ) {
            // Streams, module values and path hashes are not projected. Consume
            // the entire object before looking for another opcode.
            self.buffer.advance(total_size);
            self.expire_ms = None;
            self.saved_key.clear();
            self.parse_state = ParseState::Opcode;
            return Ok(Some(Vec::new()));
        }
        let key = self.saved_key.clone();
        match self.load_object(value_type, &key)? {
            Some(mut commands) => {
                log::debug!(
                    "parse_value: successfully parsed {} commands for key {:?}",
                    commands.len(),
                    String::from_utf8_lossy(&key)
                );

                // Add expire command if needed
                if let Some(expire_ms) = self.expire_ms {
                    let expire_cmd = RawCommand::with_args(
                        self.current_db,
                        b"PEXPIREAT",
                        vec![key.clone(), expire_ms.to_string().into_bytes()],
                    );
                    commands.push(expire_cmd);
                }

                self.expire_ms = None;
                self.saved_key.clear();
                self.parse_state = ParseState::Opcode;
                Ok(Some(commands))
            }
            None => Ok(None),
        }
    }

    // Calculate the total size needed for a value (including all nested data)
    // Returns None if we don't have enough data to determine the size
    fn calculate_value_size(&self, value_type: u8, offset: usize) -> Result<Option<usize>, String> {
        match value_type {
            RDB_TYPE_STREAM | RDB_TYPE_STREAM_2 | RDB_TYPE_STREAM_3 => {
                self.stream_size(value_type, offset)
            }
            RDB_TYPE_MODULE_2 => self.module_size(offset, false),
            RDB_TYPE_PATH_HASH => self.path_hash_size(offset),
            RDB_TYPE_HASH_METADATA => {
                let mut pos = offset;
                peek_raw!(self, pos, 8); // minimum field expiry
                for _ in 0..peek_len!(self, pos) {
                    peek_len!(self, pos); // relative field TTL
                    peek_str!(self, pos); // field
                    peek_str!(self, pos); // value
                }
                Ok(Some(pos - offset))
            }
            RDB_TYPE_HASH_LISTPACK_EX => {
                let mut pos = offset;
                peek_raw!(self, pos, 8); // minimum field expiry
                peek_str!(self, pos); // listpack of field, value, TTL triples
                Ok(Some(pos - offset))
            }
            RDB_TYPE_STRING => {
                // Just need the string data
                self.calculate_string_size(offset)
            }
            RDB_TYPE_ZSET_2 => {
                // Length + N * (string + 8 bytes for double)
                let (count, len_bytes) = match self.peek_length_at(offset)? {
                    Some(v) => v,
                    None => return Ok(None),
                };
                let mut total = len_bytes;
                let mut current_offset = offset + len_bytes;

                for _ in 0..count {
                    match self.calculate_string_size(current_offset)? {
                        Some(size) => {
                            total += size;
                            current_offset += size;
                        }
                        None => return Ok(None),
                    }
                    total += 8; // 8 bytes for f64
                    current_offset += 8;
                }
                Ok(Some(total))
            }
            RDB_TYPE_LIST | RDB_TYPE_SET | RDB_TYPE_HASH => {
                // Length + N * (field string + value string)
                let (count, len_bytes) = match self.peek_length_at(offset)? {
                    Some(v) => v,
                    None => return Ok(None),
                };
                let mut total = len_bytes;
                let mut current_offset = offset + len_bytes;

                for _ in 0..count {
                    // Field
                    match self.calculate_string_size(current_offset)? {
                        Some(size) => {
                            total += size;
                            current_offset += size;
                        }
                        None => return Ok(None),
                    }
                    if value_type != RDB_TYPE_HASH {
                        continue;
                    }
                    // Hash value
                    match self.calculate_string_size(current_offset)? {
                        Some(size) => {
                            total += size;
                            current_offset += size;
                        }
                        None => return Ok(None),
                    }
                }
                Ok(Some(total))
            }
            // For encoded types (ziplist, listpack, etc.), the data is in a single string
            RDB_TYPE_LIST_QUICKLIST_2 => {
                // Length + N strings (each string is a listpack/ziplist)
                let (count, len_bytes) = match self.peek_length_at(offset)? {
                    Some(v) => v,
                    None => return Ok(None),
                };
                let mut total = len_bytes;
                let mut current_offset = offset + len_bytes;

                for _i in 0..count {
                    // For quicklist_2, there's a 1-byte container type before each string
                    if current_offset < self.buffer.len() {
                        total += 1;
                        current_offset += 1;
                    } else {
                        return Ok(None);
                    }

                    match self.calculate_string_size(current_offset)? {
                        Some(size) => {
                            total += size;
                            current_offset += size;
                        }
                        None => return Ok(None),
                    }
                }
                Ok(Some(total))
            }
            RDB_TYPE_HASH_LISTPACK
            | RDB_TYPE_SET_INTSET
            | RDB_TYPE_SET_LISTPACK
            | RDB_TYPE_ZSET_LISTPACK => {
                // These are all stored as a single string
                self.calculate_string_size(offset)
            }
            RDB_TYPE_HASH_2 => {
                // Length-encoded count + (field + value + 8-byte expiry) * count
                let (count, len_bytes) = match self.peek_length_at(offset)? {
                    Some(v) => v,
                    None => return Ok(None),
                };
                let mut total = len_bytes;
                let mut current_offset = offset + len_bytes;
                for _ in 0..count {
                    // Field
                    match self.calculate_string_size(current_offset)? {
                        Some(size) => {
                            total += size;
                            current_offset += size;
                        }
                        None => return Ok(None),
                    }
                    // Value
                    match self.calculate_string_size(current_offset)? {
                        Some(size) => {
                            total += size;
                            current_offset += size;
                        }
                        None => return Ok(None),
                    }
                    // 8-byte expiry
                    total += 8;
                    current_offset += 8;
                }
                Ok(Some(total))
            }
            _ => {
                // Unknown type - cannot determine size
                // Return error so caller can handle gracefully
                Err(format!("unknown_rdb_type: {}", value_type))
            }
        }
    }

    fn stream_size(&self, version: u8, start: usize) -> Result<Option<usize>, String> {
        let mut pos = start;
        for _ in 0..peek_len!(self, pos) {
            peek_str!(self, pos); // radix key
            peek_str!(self, pos); // listpack
        }
        // Length and last ID. Version 2 adds first ID, max deleted ID and entries added.
        for _ in 0..if version == RDB_TYPE_STREAM { 3 } else { 8 } {
            peek_len!(self, pos);
        }
        for _ in 0..peek_len!(self, pos) {
            peek_str!(self, pos); // group name
            peek_len!(self, pos); // last delivered ID (ms, sequence)
            peek_len!(self, pos);
            if version != RDB_TYPE_STREAM {
                peek_len!(self, pos); // entries read
            }
            for _ in 0..peek_len!(self, pos) {
                peek_raw!(self, pos, 24); // pending ID and delivery timestamp
                peek_len!(self, pos); // delivery count
            }
            for _ in 0..peek_len!(self, pos) {
                peek_str!(self, pos); // consumer name
                                      // Seen time; version 3 adds active time.
                peek_raw!(self, pos, if version == RDB_TYPE_STREAM_3 { 16 } else { 8 });
                let pending = peek_len!(self, pos);
                if pending > ((self.buffer.len() - pos) / 16) as u64 {
                    return Ok(None);
                }
                pos += pending as usize * 16; // pending IDs
            }
        }
        Ok(Some(pos - start))
    }

    // Calculate size needed for a string at given offset
    fn calculate_string_size(&self, offset: usize) -> Result<Option<usize>, String> {
        if offset >= self.buffer.len() {
            return Ok(None);
        }

        let first = self.buffer[offset];
        let enc_type = (first & 0xC0) >> 6;

        if enc_type == 3 {
            // Special encoding
            let enc_subtype = first & 0x3F;
            let size = match enc_subtype {
                0 => 2, // INT8
                1 => 3, // INT16
                2 => 5, // INT32
                3 => {
                    // LZF
                    let (clen, clen_bytes) = match self.peek_length_at(offset + 1)? {
                        Some(v) => v,
                        None => return Ok(None),
                    };
                    let (_ulen, ulen_bytes) = match self.peek_length_at(offset + 1 + clen_bytes)? {
                        Some(v) => v,
                        None => return Ok(None),
                    };
                    checked_string_size(1 + clen_bytes + ulen_bytes, clen)?
                }
                _ => {
                    return Err("unknown_string_encoding".into());
                }
            };
            Ok((size <= self.buffer.len() - offset).then_some(size))
        } else {
            // Regular string
            let (str_len, len_bytes) = match self.peek_length_at(offset)? {
                Some(v) => v,
                None => return Ok(None),
            };
            let size = checked_string_size(len_bytes, str_len)?;
            Ok((size <= self.buffer.len() - offset).then_some(size))
        }
    }

    fn load_length(&mut self) -> Result<Option<u64>, String> {
        // Use peek to check if we have enough data before consuming
        match self.peek_length_at(0)? {
            Some((length, bytes_used)) => {
                // We have enough data, now consume it
                self.buffer_advance(bytes_used);
                Ok(Some(length))
            }
            None => Ok(None),
        }
    }

    fn load_string(&mut self) -> Result<Option<Vec<u8>>, String> {
        if self.buffer.is_empty() {
            return Ok(None);
        }

        let first = self.buffer[0];
        let enc_type = (first & 0xC0) >> 6;

        if enc_type == 3 {
            // Special encoding
            let enc_subtype = first & 0x3F;

            match enc_subtype {
                RDB_ENC_INT8 => {
                    if self.buffer.len() < 2 {
                        log::trace!(
                            "load_string, RDB_ENC_INT8, not enough data, state: {:?}",
                            self.parse_state
                        );
                        return Ok(None);
                    }
                    self.buffer_advance(1);
                    let val = self.buffer.get_i8();
                    log::debug!("load_string, RDB_ENC_INT8, value: {}", val);
                    Ok(Some(val.to_string().into_bytes()))
                }
                RDB_ENC_INT16 => {
                    log::debug!("load_string, RDB_ENC_INT16");
                    if self.buffer.len() < 3 {
                        log::trace!("load_string, RDB_ENC_INT16, not enough data");
                        return Ok(None);
                    }
                    self.buffer_advance(1);
                    let val = self.buffer.get_i16_le();
                    log::debug!("load_string, RDB_ENC_INT16, value: {}", val);
                    Ok(Some(val.to_string().into_bytes()))
                }
                RDB_ENC_INT32 => {
                    log::debug!("load_string, RDB_ENC_INT32");
                    if self.buffer.len() < 5 {
                        log::trace!("load_string, RDB_ENC_INT32, not enough data");
                        return Ok(None);
                    }
                    self.buffer_advance(1);
                    let val = self.buffer.get_i32_le();
                    log::debug!("load_string, RDB_ENC_INT32, value: {}", val);
                    Ok(Some(val.to_string().into_bytes()))
                }
                RDB_ENC_LZF => {
                    log::debug!("load_string, RDB_ENC_LZF");
                    // LZF: Peek at lengths without consuming to know total size needed
                    let mut peek_cursor = 1; // Will skip encoding byte

                    if self.buffer.len() < peek_cursor + 1 {
                        log::trace!("load_string, RDB_ENC_LZF, not enough data");
                        return Ok(None);
                    }

                    // Peek at compressed length
                    let (clen, clen_bytes) = match self.peek_length_at(peek_cursor)? {
                        Some((len, bytes_used)) => (len, bytes_used),
                        None => {
                            log::trace!("load_string, RDB_ENC_LZF, not enough data");
                            return Ok(None);
                        }
                    };
                    peek_cursor += clen_bytes;

                    // Peek at uncompressed length
                    let (ulen, ulen_bytes) = match self.peek_length_at(peek_cursor)? {
                        Some((len, bytes_used)) => (len, bytes_used),
                        None => {
                            log::trace!("load_string, RDB_ENC_LZF, not enough data");
                            return Ok(None);
                        }
                    };
                    peek_cursor += ulen_bytes;

                    // Check if we have all the compressed data
                    if self.buffer.len() < checked_string_size(peek_cursor, clen)? {
                        log::trace!("load_string, RDB_ENC_LZF, not enough data");
                        return Ok(None);
                    }

                    // Now we know we have everything - consume bytes
                    // The native LZF API takes unsigned 32-bit sizes. A single
                    // back-reference cannot produce more than 264 bytes.
                    if clen == 0
                        || clen > u32::MAX as u64
                        || ulen > u32::MAX as u64
                        || ulen > clen * 264
                    {
                        return Err("invalid_lzf_length".into());
                    }
                    self.buffer_advance(peek_cursor);
                    let compressed = self.buffer.split_to(clen as usize);
                    let decompressed = lzf_decompress(&compressed, ulen as usize)?;
                    log::debug!(
                        "load_string, RDB_ENC_LZF, decompressed: {}",
                        String::from_utf8_lossy(&decompressed)
                    );
                    Ok(Some(decompressed))
                }
                _ => {
                    log::trace!(
                        "load_string: unknown special encoding 0x{:02X} (enc_type={}, subtype={})",
                        first,
                        enc_type,
                        enc_subtype
                    );
                    Err("unknown_string_encoding".into())
                }
            }
        } else {
            // Regular string - peek at length first
            let (len, len_bytes) = match self.peek_length_at(0)? {
                Some((len, bytes_used)) => (len, bytes_used),
                None => {
                    log::trace!("load_string, regular string, no length");
                    return Ok(None);
                }
            };

            // Check if we have enough data for the entire string
            if self.buffer.len() < checked_string_size(len_bytes, len)? {
                log::trace!("load_string, regular string, not enough data");
                return Ok(None);
            }

            // Now consume the length and data
            let _ = self.load_length()?; // Already validated
            let data = self.buffer.split_to(len as usize).to_vec();
            log::debug!(
                "load_string, regular string, data: {:?}, ascii: {}",
                data,
                String::from_utf8_lossy(&data)
            );
            Ok(Some(data))
        }
    }

    // Peek at a length value without consuming bytes
    // Returns (length, bytes_used_for_length_encoding)
    fn peek_length_at(&self, offset: usize) -> Result<Option<(u64, usize)>, String> {
        if offset >= self.buffer.len() {
            return Ok(None);
        }

        let first = self.buffer[offset];
        let enc_type = (first & 0xC0) >> 6;

        match enc_type {
            0 => {
                // 6-bit length
                Ok(Some(((first & 0x3F) as u64, 1)))
            }
            1 => {
                // 14-bit length
                if offset + 1 >= self.buffer.len() {
                    return Ok(None);
                }
                let val = (((first & 0x3F) as u64) << 8) | (self.buffer[offset + 1] as u64);
                Ok(Some((val, 2)))
            }
            2 => {
                // 32-bit or 64-bit length
                match first {
                    0x80 => {
                        // 32-bit length
                        if offset + 4 >= self.buffer.len() {
                            return Ok(None);
                        }
                        let val = u32::from_be_bytes([
                            self.buffer[offset + 1],
                            self.buffer[offset + 2],
                            self.buffer[offset + 3],
                            self.buffer[offset + 4],
                        ]) as u64;
                        Ok(Some((val, 5)))
                    }
                    0x81 => {
                        // 64-bit length
                        if offset + 8 >= self.buffer.len() {
                            return Ok(None);
                        }
                        let val = u64::from_be_bytes([
                            self.buffer[offset + 1],
                            self.buffer[offset + 2],
                            self.buffer[offset + 3],
                            self.buffer[offset + 4],
                            self.buffer[offset + 5],
                            self.buffer[offset + 6],
                            self.buffer[offset + 7],
                            self.buffer[offset + 8],
                        ]);
                        Ok(Some((val, 9)))
                    }
                    _ => Err("invalid_length_encoding".to_string()),
                }
            }
            3 => {
                // Special encoding - not a length
                Err("special_encoding_in_length".to_string())
            }
            _ => unreachable!(),
        }
    }

    fn load_object(
        &mut self,
        value_type: u8,
        key: &[u8],
    ) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "load_object: type={} ({}), key={:?}",
            value_type,
            rdb_type_name(value_type),
            String::from_utf8_lossy(key)
        );

        let result = match value_type {
            RDB_TYPE_STRING => self.load_string_value(key),
            RDB_TYPE_LIST | RDB_TYPE_SET => {
                let count = self.load_length()?.ok_or("missing_collection_length")?;
                let mut args = vec![key.to_vec()];
                for _ in 0..count {
                    args.push(self.load_string()?.ok_or("missing_collection_element")?);
                }
                let name: &[u8] = if value_type == RDB_TYPE_LIST {
                    b"RPUSH"
                } else {
                    b"SADD"
                };
                Ok(Some(vec![RawCommand::with_args(
                    self.current_db,
                    name,
                    args,
                )]))
            }
            RDB_TYPE_ZSET_2 => self.load_zset2_value(key),
            RDB_TYPE_HASH => self.load_hash_value(key),
            RDB_TYPE_LIST_QUICKLIST_2 => self.load_quicklist2_value(key),
            RDB_TYPE_HASH_LISTPACK => self.load_hash_listpack_value(key),
            RDB_TYPE_HASH_2 => self.load_hash_2_value(key),
            RDB_TYPE_HASH_METADATA => self.load_hash_metadata_value(key),
            RDB_TYPE_HASH_LISTPACK_EX => self.load_hash_listpack_ex_value(key),
            RDB_TYPE_SET_INTSET => self.load_set_intset_value(key),
            RDB_TYPE_SET_LISTPACK => self.load_set_listpack_value(key),
            RDB_TYPE_ZSET_LISTPACK => self.load_zset_listpack_value(key),
            _ => {
                // Skip unknown type - just log and return empty commands
                log::warn!(
                    "Unknown RDB type {} for key {:?}",
                    value_type,
                    String::from_utf8_lossy(key)
                );
                Ok(Some(Vec::new()))
            }
        };

        match &result {
            Ok(Some(commands)) => log::debug!(
                "load_object: successfully loaded {} commands for key {:?}",
                commands.len(),
                String::from_utf8_lossy(key)
            ),
            Ok(None) => log::trace!("load_object: not enough data"),
            Err(e) => log::error!("load_object: error {:?}", e),
        }

        result
    }

    fn load_string_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!("load_string_value: key={:?}", String::from_utf8_lossy(key));
        match self.load_string()? {
            Some(value) => {
                let cmd = RawCommand::with_args(
                    self.current_db,
                    b"SET",
                    vec![key.to_vec(), value.clone()],
                );
                log::debug!(
                    "load_string_value: created SET command with value len={}",
                    value.len()
                );
                Ok(Some(vec![cmd]))
            }
            None => Ok(None),
        }
    }

    fn load_zset2_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        match self.load_length()? {
            Some(count) => {
                let mut members = Vec::new();
                for _ in 0..count {
                    match self.load_string()? {
                        Some(member) => {
                            if self.buffer.len() < 8 {
                                return Ok(None);
                            }
                            let score = self.buffer.get_f64_le();
                            members.push(score.to_string().into_bytes());
                            members.push(member);
                        }
                        None => return Ok(None),
                    }
                }

                let mut args = vec![key.to_vec()];
                args.extend(members);
                let cmd = RawCommand::with_args(self.current_db, b"ZADD", args);
                Ok(Some(vec![cmd]))
            }
            None => Ok(None),
        }
    }

    fn load_hash_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!("load_hash_value: key={:?}", String::from_utf8_lossy(key));
        match self.load_length()? {
            Some(count) => {
                log::debug!("load_hash_value: loading {} field-value pairs", count);
                let mut fields = Vec::new();
                for i in 0..count {
                    match self.load_string()? {
                        Some(field) => match self.load_string()? {
                            Some(value) => {
                                log::trace!("load_hash_value: loaded field-value pair {}: field={:?}, value_len={}",
                                    i, String::from_utf8_lossy(&field), value.len());
                                fields.push(field);
                                fields.push(value);
                            }
                            None => return Ok(None),
                        },
                        None => return Ok(None),
                    }
                }

                let mut args = vec![key.to_vec()];
                args.extend(fields);
                let cmd = RawCommand::with_args(self.current_db, b"HSET", args);
                log::debug!("load_hash_value: created HSET command with {} pairs", count);
                Ok(Some(vec![cmd]))
            }
            None => Ok(None),
        }
    }

    // Encoded type implementations

    fn load_quicklist2_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "load_quicklist2_value: key={:?}",
            String::from_utf8_lossy(key)
        );
        match self.load_length()? {
            Some(count) => {
                log::debug!("load_quicklist2_value: loading {} listpacks", count);
                let mut all_values = Vec::new();

                for i in 0..count {
                    // Read container type: 1 = plain, 2 = packed (LZF compressed)
                    if self.buffer.is_empty() {
                        return Ok(None);
                    }
                    let container_type = self.buffer[0];
                    let container_name = if container_type == 1 {
                        "plain"
                    } else {
                        "packed/LZF"
                    };
                    log::debug!(
                        "load_quicklist2_value: listpack {} has container type {} ({})",
                        i,
                        container_type,
                        container_name
                    );
                    self.buffer.advance(1);

                    match self.load_string()? {
                        Some(value) if container_type == 1 => all_values.push(value),
                        Some(_) if container_type != 2 => {
                            return Err("invalid_quicklist_container".into())
                        }
                        Some(listpack_bin) => {
                            log::debug!(
                                "load_quicklist2_value: parsing listpack {} with len={}",
                                i,
                                listpack_bin.len()
                            );
                            all_values.extend(parse_listpack(&listpack_bin)?);
                        }
                        None => return Ok(None),
                    }
                }

                if all_values.is_empty() {
                    return Ok(Some(Vec::new()));
                }

                let mut args = vec![key.to_vec()];
                args.extend(all_values);
                let num_elements = args.len() - 1;
                let cmd = RawCommand::with_args(self.current_db, b"RPUSH", args);
                log::debug!(
                    "load_quicklist2_value: created RPUSH command with {} total elements",
                    num_elements
                );
                Ok(Some(vec![cmd]))
            }
            None => Ok(None),
        }
    }

    fn load_hash_listpack_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "load_hash_listpack_value: key={:?}",
            String::from_utf8_lossy(key)
        );
        match self.load_string()? {
            Some(listpack_bin) => {
                log::debug!(
                    "load_hash_listpack_value: parsing listpack with len={}",
                    listpack_bin.len()
                );
                match parse_listpack(&listpack_bin) {
                    Ok(entries) => {
                        log::debug!(
                            "load_hash_listpack_value: listpack has {} entries",
                            entries.len()
                        );
                        if entries.len() % 2 != 0 {
                            return Err("odd_hash_entries".to_string());
                        }

                        let mut args = vec![key.to_vec()];
                        args.extend(entries);
                        let num_pairs = (args.len() - 1) / 2;
                        let cmd = RawCommand::with_args(self.current_db, b"HSET", args);
                        log::debug!("load_hash_listpack_value: created HSET command with {} field-value pairs", num_pairs);
                        Ok(Some(vec![cmd]))
                    }
                    Err(e) => Err(e),
                }
            }
            None => Ok(None),
        }
    }

    // Hash with per-field TTLs (type 22, Valkey 9.0+)
    // Format: length-encoded count, then for each field: string field, string value, 8-byte expiry
    // This is the same as RDB_TYPE_HASH (type 4) but with 8-byte expiry after each field-value pair
    fn load_hash_2_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!("load_hash_2_value: key={:?}", String::from_utf8_lossy(key));
        let count = match self.load_length()? {
            Some(c) => c,
            None => return Ok(None),
        };
        log::debug!(
            "load_hash_2_value: loading {} field-value pairs with 8-byte expiry",
            count
        );

        let mut args = vec![key.to_vec()];
        for i in 0..count {
            // Load field
            let field = match self.load_string()? {
                Some(f) => f,
                None => return Ok(None),
            };
            // Load value
            let value = match self.load_string()? {
                Some(v) => v,
                None => return Ok(None),
            };
            // Skip 8-byte expiry time (milliseconds)
            if self.buffer.len() < 8 {
                return Ok(None);
            }
            let expiry = self.buffer.get_u64_le();
            log::trace!(
                "load_hash_2_value: pair {} field={:?} expiry={}",
                i,
                String::from_utf8_lossy(&field),
                expiry
            );

            args.push(field);
            args.push(value);
        }

        if args.len() == 1 {
            return Ok(Some(Vec::new()));
        }

        let num_items = (args.len() - 1) / 2;
        let cmd = RawCommand::with_args(self.current_db, b"HSET", args);
        log::debug!(
            "load_hash_2_value: created HSET command with {} pairs",
            num_items
        );
        Ok(Some(vec![cmd]))
    }

    // Redis 7.4+ hash with field TTLs: 8-byte minimum expiry, then
    // (relative TTL, field, value) triples. Like HASH_2, field TTLs are not
    // projected; the primary propagates HDEL when a field expires.
    fn load_hash_metadata_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        self.buffer.advance(8);
        let count = self.load_length()?.ok_or("missing_hash_length")?;
        let mut args = vec![key.to_vec()];
        for _ in 0..count {
            self.load_length()?.ok_or("missing_hash_ttl")?;
            args.push(self.load_string()?.ok_or("missing_hash_field")?);
            args.push(self.load_string()?.ok_or("missing_hash_value")?);
        }
        Ok(Some(self.hset_command(args)))
    }

    // Redis 7.4+ listpack hash with field TTLs: 8-byte minimum expiry, then a
    // listpack of (field, value, TTL) triples.
    fn load_hash_listpack_ex_value(
        &mut self,
        key: &[u8],
    ) -> Result<Option<Vec<RawCommand>>, String> {
        self.buffer.advance(8);
        let listpack = self.load_string()?.ok_or("missing_hash_listpack")?;
        let entries = parse_listpack(&listpack)?;
        if entries.len() % 3 != 0 {
            return Err("invalid_hash_listpack_ex_entries".into());
        }
        let mut args = vec![key.to_vec()];
        for [field, value, _ttl] in entries.as_chunks::<3>().0 {
            args.push(field.clone());
            args.push(value.clone());
        }
        Ok(Some(self.hset_command(args)))
    }

    fn hset_command(&self, args: Vec<Vec<u8>>) -> Vec<RawCommand> {
        if args.len() == 1 {
            return Vec::new();
        }
        vec![RawCommand::with_args(self.current_db, b"HSET", args)]
    }

    fn load_set_intset_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "load_set_intset_value: key={:?}",
            String::from_utf8_lossy(key)
        );
        match self.load_string()? {
            Some(intset_bin) => {
                log::debug!(
                    "load_set_intset_value: parsing intset with len={}",
                    intset_bin.len()
                );
                match parse_intset(&intset_bin) {
                    Ok(integers) => {
                        log::debug!(
                            "load_set_intset_value: intset has {} integers",
                            integers.len()
                        );
                        let members: Vec<Vec<u8>> = integers
                            .iter()
                            .map(|i| i.to_string().into_bytes())
                            .collect();

                        let mut args = vec![key.to_vec()];
                        args.extend(members);
                        let cmd = RawCommand::with_args(self.current_db, b"SADD", args);
                        log::debug!(
                            "load_set_intset_value: created SADD command with {} members",
                            integers.len()
                        );
                        Ok(Some(vec![cmd]))
                    }
                    Err(e) => Err(e),
                }
            }
            None => Ok(None),
        }
    }

    fn load_set_listpack_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "load_set_listpack_value: key={:?}",
            String::from_utf8_lossy(key)
        );
        match self.load_string()? {
            Some(listpack_bin) => {
                log::debug!(
                    "load_set_listpack_value: parsing listpack with len={}",
                    listpack_bin.len()
                );
                match parse_listpack(&listpack_bin) {
                    Ok(entries) => {
                        log::debug!(
                            "load_set_listpack_value: listpack has {} entries",
                            entries.len()
                        );
                        let num_items = entries.len();
                        let mut args = vec![key.to_vec()];
                        args.extend(entries);
                        let cmd = RawCommand::with_args(self.current_db, b"SADD", args);
                        log::debug!(
                            "load_set_listpack_value: created SADD command with {} members",
                            num_items
                        );
                        Ok(Some(vec![cmd]))
                    }
                    Err(e) => Err(e),
                }
            }
            None => Ok(None),
        }
    }

    fn load_zset_listpack_value(&mut self, key: &[u8]) -> Result<Option<Vec<RawCommand>>, String> {
        log::debug!(
            "load_zset_listpack_value: key={:?}",
            String::from_utf8_lossy(key)
        );
        match self.load_string()? {
            Some(listpack_bin) => {
                log::debug!(
                    "load_zset_listpack_value: parsing listpack with len={}",
                    listpack_bin.len()
                );
                match parse_listpack(&listpack_bin) {
                    Ok(entries) => {
                        log::debug!(
                            "load_zset_listpack_value: listpack has {} entries",
                            entries.len()
                        );
                        if entries.len() % 2 != 0 {
                            return Err("odd_zset_entries".to_string());
                        }

                        // Convert member, score pairs to score, member for ZADD
                        let mut args = vec![key.to_vec()];
                        let mut i = 0;
                        while i < entries.len() {
                            let member = &entries[i];
                            let score_bin = &entries[i + 1];

                            // Parse score
                            let score = binary_to_float_safe(score_bin);
                            args.push(score.to_string().into_bytes());
                            args.push(member.clone());
                            i += 2;
                        }

                        let num_items = (args.len() - 1) / 2;
                        let cmd = RawCommand::with_args(self.current_db, b"ZADD", args);
                        log::debug!(
                            "load_zset_listpack_value: created ZADD command with {} members",
                            num_items
                        );
                        Ok(Some(vec![cmd]))
                    }
                    Err(e) => Err(e),
                }
            }
            None => Ok(None),
        }
    }
}

fn checked_string_size(header: usize, length: u64) -> Result<usize, String> {
    usize::try_from(length)
        .ok()
        .and_then(|len| header.checked_add(len))
        .ok_or_else(|| "invalid_string_length".into())
}

fn lzf_decompress(compressed: &[u8], expected_len: usize) -> Result<Vec<u8>, String> {
    extern "C" {
        fn lzf_decompress(
            in_data: *const u8,
            in_len: libc::c_uint,
            out_data: *mut u8,
            out_len: libc::c_uint,
        ) -> libc::c_uint;
    }

    let mut output = vec![0u8; expected_len];

    unsafe {
        let result = lzf_decompress(
            compressed.as_ptr(),
            compressed.len() as libc::c_uint,
            output.as_mut_ptr(),
            expected_len as libc::c_uint,
        );

        if result == 0 {
            return Err("lzf_decompression_failed".to_string());
        }

        if result as usize != expected_len {
            return Err("lzf_size_mismatch".to_string());
        }
    }

    Ok(output)
}

// Helper function to convert binary to float safely
fn binary_to_float_safe(bin: &[u8]) -> f64 {
    // Try to parse as float
    if let Ok(s) = std::str::from_utf8(bin) {
        if let Ok(f) = s.parse::<f64>() {
            return f;
        }
        // Try as integer
        if let Ok(i) = s.parse::<i64>() {
            return i as f64;
        }
    }
    0.0
}

// Parse intset format
fn parse_intset(data: &[u8]) -> Result<Vec<i64>, String> {
    log::debug!("parse_intset: parsing intset with len={}", data.len());
    if data.len() < 8 {
        return Err("intset_too_small".to_string());
    }

    let mut buf = BytesMut::from(data);
    let encoding = buf.get_u32_le();
    let length = buf.get_u32_le();

    let encoding_bits = match encoding {
        2 => "16-bit",
        4 => "32-bit",
        8 => "64-bit",
        _ => "unknown",
    };
    log::debug!(
        "parse_intset: encoding={} ({}), length={}",
        encoding,
        encoding_bits,
        length
    );

    let mut integers = Vec::new();

    for i in 0..length {
        let val = match encoding {
            2 => {
                // 16-bit integers
                if buf.len() < 2 {
                    return Err("intset_entry_too_short".to_string());
                }
                let v = buf.get_i16_le() as i64;
                log::trace!("parse_intset: element {} = {} (16-bit)", i, v);
                v
            }
            4 => {
                // 32-bit integers
                if buf.len() < 4 {
                    return Err("intset_entry_too_short".to_string());
                }
                let v = buf.get_i32_le() as i64;
                log::trace!("parse_intset: element {} = {} (32-bit)", i, v);
                v
            }
            8 => {
                // 64-bit integers
                if buf.len() < 8 {
                    return Err("intset_entry_too_short".to_string());
                }
                let v = buf.get_i64_le();
                log::trace!("parse_intset: element {} = {} (64-bit)", i, v);
                v
            }
            _ => return Err("unknown_intset_encoding".to_string()),
        };
        integers.push(val);
    }

    log::debug!("parse_intset: parsed {} integers", integers.len());
    Ok(integers)
}

// Calculate listpack back length size based on entry size
fn calculate_backlen_size(entry_size: usize) -> usize {
    if entry_size <= 127 {
        1
    } else if entry_size < 16383 {
        2
    } else if entry_size < 2_097_151 {
        3
    } else if entry_size < 268_435_455 {
        4
    } else {
        5
    }
}

// Parse listpack format
fn parse_listpack(data: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    log::debug!("parse_listpack: parsing listpack with len={}", data.len());
    if data.len() < 6 {
        return Err("listpack_too_small".to_string());
    }

    let mut buf = BytesMut::from(data);

    if buf.get_u32_le() as usize != data.len() {
        return Err("invalid_listpack_size".into());
    }
    let num_entries = buf.get_u16_le();
    log::debug!(
        "parse_listpack: listpack header reports {} entries",
        num_entries
    );

    let mut entries = Vec::new();

    while !buf.is_empty() && buf[0] != 0xff {
        entries.push(parse_listpack_entry(&mut buf)?);
    }
    if buf.as_ref() != [0xff] || (num_entries != u16::MAX && entries.len() != num_entries as usize)
    {
        return Err("invalid_listpack_end".into());
    }

    log::debug!("parse_listpack: parsed {} entries", entries.len());
    Ok(entries)
}

fn parse_listpack_entry(buf: &mut BytesMut) -> Result<Vec<u8>, String> {
    if buf.is_empty() {
        return Err("listpack_entry_empty".to_string());
    }

    let enc = buf[0];
    buf.advance(1);

    match enc & 0x80 {
        0 => {
            // 7-bit unsigned integer
            let val = enc & 0x7F;
            log::trace!("parse_listpack_entry: 7-bit unsigned integer val={}", val);
            if buf.is_empty() {
                return Err("listpack_entry_no_backlen".to_string());
            }
            buf.advance(1); // Skip backlen
            Ok(val.to_string().into_bytes())
        }
        0x80 => {
            match enc & 0xC0 {
                0x80 => {
                    // 6-bit string
                    let len = (enc & 0x3F) as usize;
                    log::trace!("parse_listpack_entry: 6-bit string len={}", len);
                    if buf.len() < len + 1 {
                        return Err("listpack_entry_string_too_short".to_string());
                    }
                    let data = buf.split_to(len).to_vec();
                    buf.advance(1); // Skip backlen
                    Ok(data)
                }
                0xC0 => {
                    match enc & 0xF0 {
                        0xC0 | 0xD0 => {
                            // 13-bit signed integer
                            if buf.len() < 2 {
                                return Err("listpack_entry_int_too_short".to_string());
                            }
                            let next_byte = buf[0];
                            buf.advance(1);
                            let val = (((enc & 0x1F) as u16) << 8) | (next_byte as u16);
                            let signed_val = if val >= 4096 {
                                (val as i16) - 8192
                            } else {
                                val as i16
                            };
                            log::trace!(
                                "parse_listpack_entry: 13-bit signed integer val={}",
                                signed_val
                            );
                            buf.advance(1); // Skip backlen
                            Ok(signed_val.to_string().into_bytes())
                        }
                        0xE0 => {
                            // 12-bit string
                            if buf.is_empty() {
                                return Err("listpack_entry_string_too_short".to_string());
                            }
                            let next_byte = buf[0];
                            buf.advance(1);
                            let len = (((enc & 0x0F) as usize) << 8) | (next_byte as usize);
                            log::trace!("parse_listpack_entry: 12-bit string len={}", len);
                            let backlen_size = calculate_backlen_size(2 + len);
                            if buf.len() < len + backlen_size {
                                return Err("listpack_entry_string_too_short".to_string());
                            }
                            let data = buf.split_to(len).to_vec();
                            buf.advance(backlen_size);
                            Ok(data)
                        }
                        0xF0 => {
                            match enc {
                                0xF0 => {
                                    // 32-bit string
                                    if buf.len() < 4 {
                                        return Err("listpack_entry_string_too_short".to_string());
                                    }
                                    let len = buf.get_u32_le() as usize;
                                    log::trace!("parse_listpack_entry: 32-bit string len={}", len);
                                    let backlen_size = calculate_backlen_size(5 + len);
                                    if buf.len() < len + backlen_size {
                                        return Err("listpack_entry_string_too_short".to_string());
                                    }
                                    let data = buf.split_to(len).to_vec();
                                    buf.advance(backlen_size);
                                    Ok(data)
                                }
                                0xF1 => {
                                    // 16-bit signed integer
                                    if buf.len() < 3 {
                                        return Err("listpack_entry_int_too_short".to_string());
                                    }
                                    let val = buf.get_i16_le();
                                    log::trace!(
                                        "parse_listpack_entry: 16-bit signed integer val={}",
                                        val
                                    );
                                    buf.advance(1); // Skip backlen
                                    Ok(val.to_string().into_bytes())
                                }
                                0xF2 => {
                                    // 24-bit signed integer
                                    if buf.len() < 4 {
                                        return Err("listpack_entry_int_too_short".to_string());
                                    }
                                    let low = buf.get_u8() as i32;
                                    let mid = buf.get_u8() as i32;
                                    let high = buf.get_i8() as i32;
                                    let val = low | (mid << 8) | (high << 16);
                                    log::trace!(
                                        "parse_listpack_entry: 24-bit signed integer val={}",
                                        val
                                    );
                                    buf.advance(1); // Skip backlen
                                    Ok(val.to_string().into_bytes())
                                }
                                0xF3 => {
                                    // 32-bit signed integer
                                    if buf.len() < 5 {
                                        return Err("listpack_entry_int_too_short".to_string());
                                    }
                                    let val = buf.get_i32_le();
                                    log::trace!(
                                        "parse_listpack_entry: 32-bit signed integer val={}",
                                        val
                                    );
                                    buf.advance(1); // Skip backlen
                                    Ok(val.to_string().into_bytes())
                                }
                                0xF4 => {
                                    // 64-bit signed integer
                                    if buf.len() < 9 {
                                        return Err("listpack_entry_int_too_short".to_string());
                                    }
                                    let val = buf.get_i64_le();
                                    log::trace!(
                                        "parse_listpack_entry: 64-bit signed integer val={}",
                                        val
                                    );
                                    buf.advance(1); // Skip backlen
                                    Ok(val.to_string().into_bytes())
                                }
                                _ => Err("unknown_listpack_encoding".to_string()),
                            }
                        }
                        _ => Err("invalid_listpack_encoding".to_string()),
                    }
                }
                _ => Err("invalid_listpack_encoding".to_string()),
            }
        }
        _ => Err("invalid_listpack_encoding".to_string()),
    }
}

// NIFs

#[rustler::nif(name = "rdb_create")]
fn create_parser(env: Env) -> ResourceArc<RDBParser> {
    ResourceArc::new(RDBParser::new(env.pid()))
}

#[rustler::nif(name = "rdb_data")]
fn feed_data<'a>(env: Env<'a>, parser: ResourceArc<RDBParser>, data: Binary) -> Term<'a> {
    if parser.pid != env.pid() {
        return (atoms::error(), "parser_not_owned".to_string()).encode(env);
    }

    match parser.feed_data(data.as_slice()) {
        Ok(commands) => {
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

            // Check if finished
            let finished = parser.state.borrow().finished;

            if finished {
                // Return {:ok, commands} - finished parsing
                (atoms::ok(), result).encode(env)
            } else {
                // Return {:ok, commands, parser} - more data needed
                // Parser has been mutated in place, just return the same resource
                (atoms::ok(), result, parser).encode(env)
            }
        }
        Err(e) => (atoms::error(), e).encode(env),
    }
}

pub fn load(env: Env) -> bool {
    env.register::<RDBParser>().is_ok()
}
