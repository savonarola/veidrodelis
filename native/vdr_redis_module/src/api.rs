use crate::{execute, Argument, Mode};
use std::ffi::{c_char, c_int, c_long, c_void, CStr};
use std::panic::catch_unwind;
use std::slice;

type Ctx = *mut c_void;
type Arg = *mut c_void;
type Callback = unsafe extern "C" fn(Ctx, *mut Arg, c_int) -> c_int;

// redismodule.h initializes these function pointers before registering callbacks.
extern "C" {
    fn vdr_init(
        ctx: Ctx,
        pack: Callback,
        unpack: Callback,
        read: Callback,
        write: Callback,
    ) -> c_int;
    fn vdr_call(ctx: Ctx, args: *mut Arg, count: usize, write: c_int) -> c_int;
    static RedisModule_AutoMemory: unsafe extern "C" fn(Ctx);
    static RedisModule_StringPtrLen: unsafe extern "C" fn(Arg, *mut usize) -> *const u8;
    static RedisModule_CreateString: unsafe extern "C" fn(Ctx, *const u8, usize) -> Arg;
    static RedisModule_WrongArity: unsafe extern "C" fn(Ctx) -> c_int;
    static RedisModule_ReplyWithError: unsafe extern "C" fn(Ctx, *const c_char) -> c_int;
    static RedisModule_ReplyWithStringBuffer: unsafe extern "C" fn(Ctx, *const u8, usize) -> c_int;
    static RedisModule_ReplyWithArray: unsafe extern "C" fn(Ctx, c_long) -> c_int;
    static RedisModule_ReplySetArrayLength: unsafe extern "C" fn(Ctx, c_long);
    static RedisModule_ReplyWithNull: unsafe extern "C" fn(Ctx) -> c_int;
    static RedisModule_ReplyWithBool: unsafe extern "C" fn(Ctx, c_int) -> c_int;
    static RedisModule_ReplyWithLongLong: unsafe extern "C" fn(Ctx, i64) -> c_int;
    static RedisModule_ReplyWithBigNumber: unsafe extern "C" fn(Ctx, *const u8, usize) -> c_int;
    static RedisModule_ReplyWithDouble: unsafe extern "C" fn(Ctx, f64) -> c_int;
}

pub enum Reply<'a> {
    Bytes(&'a [u8]),
    Begin,
    Null,
    Bool(bool),
    Integer(i64),
    BigNumber(&'a str),
    Double(f64),
}

pub struct Request<'a> {
    ctx: Ctx,
    argv: &'a [Arg],
}

impl Request<'_> {
    pub fn args(&self) -> Vec<&[u8]> {
        self.argv
            .iter()
            .map(|&arg| {
                let mut len = 0;
                // Redis keeps argv alive for this callback. The borrow ends before forwarding.
                unsafe {
                    let ptr = RedisModule_StringPtrLen(arg, &mut len);
                    slice::from_raw_parts(ptr, len)
                }
            })
            .collect()
    }

    pub fn forward(&mut self, args: Vec<Argument>, write: bool) -> c_int {
        // AutoMemory releases strings and the native call reply after the callback.
        unsafe {
            RedisModule_AutoMemory(self.ctx);
            let mut raw: Vec<_> = args
                .into_iter()
                .map(|arg| match arg {
                    Argument::Original(i) => self.argv[i],
                    Argument::Packed(b) => RedisModule_CreateString(self.ctx, b.as_ptr(), b.len()),
                })
                .collect();
            vdr_call(self.ctx, raw.as_mut_ptr(), raw.len(), write.into())
        }
    }

    pub fn wrong_arity(&self) -> c_int {
        unsafe { RedisModule_WrongArity(self.ctx) }
    }

    pub fn end_array(&self, count: usize) {
        unsafe { RedisModule_ReplySetArrayLength(self.ctx, count as c_long) }
    }

    pub fn reply(&self, value: Reply) {
        // Redis copies the buffers synchronously and retains no Rust references.
        unsafe {
            match value {
                Reply::Bytes(b) => RedisModule_ReplyWithStringBuffer(self.ctx, b.as_ptr(), b.len()),
                Reply::Begin => RedisModule_ReplyWithArray(self.ctx, -1),
                Reply::Null => RedisModule_ReplyWithNull(self.ctx),
                Reply::Bool(b) => RedisModule_ReplyWithBool(self.ctx, b.into()),
                Reply::Integer(n) => RedisModule_ReplyWithLongLong(self.ctx, n),
                Reply::BigNumber(s) => {
                    RedisModule_ReplyWithBigNumber(self.ctx, s.as_ptr(), s.len())
                }
                Reply::Double(n) => RedisModule_ReplyWithDouble(self.ctx, n),
            };
        }
    }
}

macro_rules! callback {
    ($name:ident, $mode:ident) => {
        unsafe extern "C" fn $name(ctx: Ctx, argv: *mut Arg, argc: c_int) -> c_int {
            // Redis supplies the command name followed by argc - 1 arguments.
            let argv = &slice::from_raw_parts(argv, argc as usize)[1..];
            match catch_unwind(|| execute(&mut Request { ctx, argv }, Mode::$mode)) {
                Ok(Ok(status)) => status,
                Ok(Err(message)) => RedisModule_ReplyWithError(ctx, message.as_ptr()),
                Err(_) => RedisModule_ReplyWithError(ctx, c"ERR tuple command failed".as_ptr()),
            }
        }
    };
}

callback!(pack, Pack);
callback!(unpack, Unpack);
callback!(read, Read);
callback!(write, Write);

#[no_mangle]
unsafe extern "C" fn RedisModule_OnLoad(ctx: Ctx, _: *mut Arg, argc: c_int) -> c_int {
    if argc != 0 {
        return 1;
    }
    vdr_init(ctx, pack, unpack, read, write)
}

pub type Result<T> = std::result::Result<T, &'static CStr>;
