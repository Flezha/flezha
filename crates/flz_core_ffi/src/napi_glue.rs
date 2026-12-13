//! N-API bindings over this crate's C ABI for the Node SDK's native binding,
//! one export per C entry point.
//!
//! A `worker_thread` is a separate isolate with its own module instance, so
//! the one context lives in [`CONTEXT`], a process global every isolate
//! reaches. The event-loop rule is [`off_loop`]: `flz_core_poll` is never
//! exported (the fetchers in [`crate::napi_host`] drive it), and every other
//! blocking entry point answers a promise resolved from the host's own
//! growable pool — under the default overflow policy a completion parks
//! until the consumer's mailbox drains, and the consumer drains only when its
//! handler runs on an event loop. Payload `Vec`s move into `Buffer`s without
//! copying.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicPtr, Ordering};

use flz_core::schema;
use napi::bindgen_prelude::*;
use napi::ValueType;
use napi_derive::napi;

use crate::veneer::{self, shape, CtxPtr, Refusal};
use crate::FlzContext;

/// The one context this process holds. Null until `contextNew`.
static CONTEXT: AtomicPtr<FlzContext> = AtomicPtr::new(std::ptr::null_mut());

/// The one mapping of a refusal onto a JavaScript error: its message is always
/// the JSON error document, so the SDK builds its one error type from it. A
/// value the binding could not map carries no code of its own, so it rides as
/// `internal.uncatalogued` naming what went wrong.
impl From<Refusal> for Error {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Core(document) | Refusal::Schema(document) => {
                Error::new(Status::GenericFailure, document)
            }
            Refusal::Shape(text) => Error::new(Status::InvalidArg, crate::veneer::document(text)),
        }
    }
}

/// A refusal of the binding's own lifecycle, as the same document.
fn refused(code: &str) -> Error {
    Error::new(
        Status::InvalidArg,
        flz_core::FlezhaError::with(code, []).json(),
    )
}

/// The live context, or the refusal of a call made before `contextNew`.
pub(crate) fn context() -> Result<CtxPtr> {
    let ptr = CONTEXT.load(Ordering::Acquire);
    if ptr.is_null() {
        return Err(refused("runtime.runner_not_started"));
    }
    Ok(CtxPtr::of(ptr))
}

/// Run one blocking ABI call off the event loop, and answer a promise with it.
///
/// The single place the event-loop rule is implemented. Every entry point that
/// can park goes through here, so "no blocking core call runs on a JavaScript
/// thread" is a property of one function rather than of four correct copies —
/// and the pool the work lands on is the growable one, which is what keeps a
/// parked completion from exhausting it.
fn off_loop<'a, T, F>(env: &'a Env, ctx: CtxPtr, work: F) -> Result<Object<'a>>
where
    T: ToNapiValue + Send + 'static,
    F: FnOnce(CtxPtr) -> Result<T> + Send + 'static,
{
    off_loop_building(env, ctx, work, |_, value| Ok(value))
}

/// [`off_loop`] where the answer is a JavaScript value the pool cannot make:
/// the blocking call runs on the pool and `build` runs back on the loop,
/// which is the only thread holding an `Env`.
fn off_loop_building<'a, R, T, F, B>(
    env: &'a Env,
    ctx: CtxPtr,
    work: F,
    build: B,
) -> Result<Object<'a>>
where
    R: Send + 'static,
    T: ToNapiValue + 'static,
    F: FnOnce(CtxPtr) -> Result<R> + Send + 'static,
    B: FnOnce(Env, R) -> Result<T> + Send + 'static,
{
    let (deferred, promise) = env.create_deferred::<T, _>()?;
    crate::napi_host::blocking_pool().submit(move || match work(ctx) {
        Ok(value) => deferred.resolve(move |env| build(env, value)),
        Err(failure) => deferred.reject(failure),
    });
    Ok(promise)
}

// ---------------------------------------------------------------------------
// The decoded activation, as JavaScript sees it.
//
// The veneer decodes postcard on the Rust side (`schema::decode_activation`)
// so the SDK never carries a second implementation of the wire contract. The
// shape is flat with a `kind` discriminator rather than a union, because napi
// object mapping has no sum type and a discriminated record is what JavaScript
// switches on anyway. Which key carries which field is `veneer::shape`'s; this
// module says only how JavaScript builds and reads a value, in camelCase.
//
// The values are built on the JavaScript thread, inside the threadsafe
// function's callback: a fetcher thread has no `Env`, and the objects had to
// be built there in any case.
// ---------------------------------------------------------------------------

/// One property of an object, absent when the key is missing or carries
/// `undefined` / `null`.
///
/// Deliberately not `Object::get`, which is four N-API calls per read: it
/// mints a JavaScript string for the key (`napi_create_string_utf8`), reads
/// through `napi_get_property`, and calls `napi_typeof` — and the caller then
/// needs its own `napi_typeof` to tell an absent key from an explicit `null`.
/// `napi_get_named_property` takes the key as a C string, which V8 interns, so
/// one read plus one `napi_typeof` answers the same question.
fn named<'env>(map: &Object<'env>, key: &str) -> Result<Option<Unknown<'env>>> {
    let found: Unknown<'env> = map.get_named_property_unchecked(key)?;
    Ok(match found.get_type()? {
        ValueType::Undefined | ValueType::Null => None,
        _ => Some(found),
    })
}

/// A `BigInt` argument as the `u64` the ABI takes. Also what the shape's
/// numeric reader answers with, so an out-of-range integer is refused in one
/// place whether it arrives as an argument or inside an answer.
fn from_big(what: &str, v: &BigInt) -> Result<u64> {
    let (_, value, lossless) = v.get_u64();
    if !lossless {
        return Err(Error::new(
            Status::InvalidArg,
            format!("{what} does not fit an unsigned 64-bit integer"),
        ));
    }
    Ok(value)
}

/// The JavaScript half of [`shape::Sink`] and [`shape::Source`]: a handle over
/// the environment of the loop the value belongs to, not state.
#[derive(Clone, Copy)]
pub struct Values<'env>(Env, PhantomData<&'env ()>);

impl<'env> Values<'env> {
    pub fn of(env: Env) -> Self {
        Self(env, PhantomData)
    }

    /// One JavaScript value, type-erased so every `Sink` method answers the
    /// same type.
    fn erased<T: ToNapiValue>(&self, value: T) -> Result<Unknown<'env>> {
        let raw = unsafe { T::to_napi_value(self.0.raw(), value)? };
        unsafe { Unknown::from_napi_value(self.0.raw(), raw) }
    }

    fn read<T: FromNapiValue>(&self, value: &Unknown<'env>) -> Result<T> {
        unsafe { T::from_napi_value(self.0.raw(), value.raw()) }
    }

    fn refused<T>(what: &str, expected: &str) -> Result<T> {
        Err(Error::new(
            Status::InvalidArg,
            format!("{what} must be {expected}"),
        ))
    }
}

impl<'env> shape::Sink for Values<'env> {
    type Value = Unknown<'env>;
    type Map = Object<'env>;
    type List = Vec<Unknown<'env>>;
    type Error = Error;

    const CAMEL: bool = true;

    fn map(&self) -> Result<Object<'env>> {
        Object::new(&self.0)
    }

    fn set(&self, map: &mut Object<'env>, key: shape::Key, value: Unknown<'env>) -> Result<()> {
        map.set(key.spell(<Self as shape::Sink>::CAMEL), value)
    }

    fn finish_map(&self, map: Object<'env>) -> Result<Unknown<'env>> {
        unsafe { Unknown::from_napi_value(self.0.raw(), map.raw()) }
    }

    fn list(&self, capacity: usize) -> Result<Vec<Unknown<'env>>> {
        Ok(Vec::with_capacity(capacity))
    }

    fn push(&self, list: &mut Vec<Unknown<'env>>, value: Unknown<'env>) -> Result<()> {
        list.push(value);
        Ok(())
    }

    fn finish_list(&self, list: Vec<Unknown<'env>>) -> Result<Unknown<'env>> {
        self.erased(Array::from_vec(&self.0, list)?)
    }

    /// The payload `Vec` moves into the `Buffer`, so it reaches the handler
    /// with no copy beyond the one postcard already made.
    fn bytes(&self, v: Vec<u8>) -> Result<Unknown<'env>> {
        self.erased(Buffer::from(v))
    }

    fn text(&self, v: String) -> Result<Unknown<'env>> {
        self.erased(v)
    }

    fn word(&self, v: &'static str) -> Result<Unknown<'env>> {
        self.erased(v)
    }

    fn pair(&self, key: String, value: String) -> Result<Unknown<'env>> {
        let mut out = Object::new(&self.0)?;
        out.set(shape::KEY.camel, key)?;
        out.set(shape::VALUE.camel, value)?;
        self.finish_map(out)
    }

    fn u64(&self, v: u64) -> Result<Unknown<'env>> {
        self.erased(BigInt::from(v))
    }

    fn u32(&self, v: u32) -> Result<Unknown<'env>> {
        self.erased(v)
    }

    fn bool(&self, v: bool) -> Result<Unknown<'env>> {
        self.erased(v)
    }
}

impl<'env> shape::Source for Values<'env> {
    type Value = Unknown<'env>;
    type Map = Object<'env>;
    type Error = Error;

    const CAMEL: bool = true;

    fn get(&self, map: &Object<'env>, key: shape::Key) -> Result<Option<Unknown<'env>>> {
        named(map, key.spell(<Self as shape::Source>::CAMEL))
    }

    fn map(&self, v: &Unknown<'env>, what: &str) -> Result<Object<'env>> {
        self.read(v).or_else(|_| Self::refused(what, "an object"))
    }

    fn text(&self, v: &Unknown<'env>) -> Result<String> {
        self.read(v)
    }

    fn bytes(&self, v: &Unknown<'env>, what: &str) -> Result<Vec<u8>> {
        match self.read::<Buffer>(v) {
            Ok(buffer) => Ok(buffer.to_vec()),
            Err(_) => Self::refused(what, "a Buffer"),
        }
    }

    fn u64(&self, v: &Unknown<'env>, what: &str) -> Result<u64> {
        from_big(what, &self.read::<BigInt>(v)?)
    }

    fn u32(&self, v: &Unknown<'env>) -> Result<u32> {
        self.read(v)
    }

    fn bool(&self, v: &Unknown<'env>) -> Result<bool> {
        self.read(v)
    }

    fn items(&self, v: &Unknown<'env>) -> Result<Vec<Unknown<'env>>> {
        let array = self.read::<Array<'env>>(v)?;
        let mut out = Vec::with_capacity(array.len() as usize);
        for index in 0..array.len() {
            match array.get::<Unknown<'env>>(index)? {
                Some(value) => out.push(value),
                None => return Self::refused("a list entry", "present"),
            }
        }
        Ok(out)
    }

    fn pair(&self, v: &Unknown<'env>) -> Result<(String, String)> {
        let entry = self.map(v, "a metadata entry")?;
        match (
            named(&entry, shape::KEY.camel)?,
            named(&entry, shape::VALUE.camel)?,
        ) {
            (Some(key), Some(value)) => Ok((self.read(&key)?, self.read(&value)?)),
            _ => Self::refused("a metadata entry", "a { key, value } pair"),
        }
    }
}

// ---------------------------------------------------------------------------
// The entry points. Every one below corresponds to exactly one C entry point.
// ---------------------------------------------------------------------------

/// The activation schema version this native binary speaks.
#[napi]
pub fn schema_version() -> u32 {
    crate::flz_core_schema_version()
}

/// Create the process context, negotiating the schema version. Throws naming
/// both versions on a mismatch, before any controller connection is attempted.
#[napi]
pub fn context_new(shim_schema_version: u32) -> Result<()> {
    if !CONTEXT.load(Ordering::Acquire).is_null() {
        return Err(refused("runtime.runner_already_running"));
    }
    let ctx = veneer::context_new(shim_schema_version)?;
    CONTEXT.store(ctx, Ordering::Release);
    Ok(())
}

/// Destroy the process context. The host's threads must already be stopped.
#[napi]
pub fn context_free() {
    let ctx = CONTEXT.swap(std::ptr::null_mut(), Ordering::AcqRel);
    if !ctx.is_null() {
        veneer::context_free(CtxPtr::of(ctx));
    }
}

/// Declare one host class from its JSON declaration. Throws the core's refusal.
#[napi]
pub fn declare_class(json: Buffer) -> Result<()> {
    Ok(veneer::declare_class(context()?, &json)?)
}

/// Judge one host class declaration without registering it. Answers the
/// derived declaration as JSON; throws the core's error document on a
/// refusal, whose `details.issues` lists every issue.
#[napi]
pub fn check_class(json: Buffer) -> Result<Buffer> {
    Ok(veneer::check_class(context()?, &json)?.into())
}

/// Undeclare a class. Asynchronous: after start it waits for the runner's
/// live-instance check, off the event loop.
#[napi(ts_return_type = "Promise<void>")]
pub fn undeclare_class<'a>(env: &'a Env, factory_id: String) -> Result<Object<'a>> {
    let factory_id = veneer::c_string("factory id", &factory_id)?;
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::undeclare_class(ctx, &factory_id)?)
    })
}

/// Connect to the controller and start the runner loop. Asynchronous: the ABI
/// call waits for the connect confirmation, up to `FLEZHA_RUNNER_START_WAIT_MS`,
/// which is time an event loop may not spend inside native code.
#[napi(ts_return_type = "Promise<void>")]
pub fn start<'a>(env: &'a Env, namespace: String) -> Result<Object<'a>> {
    let namespace = veneer::c_string("namespace", &namespace)?;
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::start(ctx, &namespace)?)
    })
}

/// Start the declared class as a local run: no controller, no socket. The
/// alternative to [`start`], never an addition. The host keeps driving its
/// own fetchers, which is what runs the tasklets.
#[napi]
pub fn local_start(factory_id: String, relay_id: String) -> Result<()> {
    let ctx = context()?;
    let factory = veneer::c_string("factory id", &factory_id)?;
    let relay = veneer::c_string("relay id", &relay_id)?;
    Ok(veneer::local_start(ctx, &factory, &relay)?)
}

/// Queue the declared sink `channel` for [`local_next_output`]. A channel the
/// declaration does not carry is refused here, by name.
#[napi]
pub fn local_on_sink(channel: String) -> Result<()> {
    let ctx = context()?;
    let channel = veneer::c_string("output channel", &channel)?;
    Ok(veneer::local_on_sink(ctx, &channel)?)
}

/// Feed one value's wire bytes to a declared entry channel. Asynchronous: the
/// entry path parks while the consumer's mailbox is full, and the mailbox
/// drains only when a handler runs on an event loop.
#[napi(ts_return_type = "Promise<void>")]
pub fn local_feed<'a>(env: &'a Env, channel: String, payload: Buffer) -> Result<Object<'a>> {
    let channel = veneer::c_string("entry channel", &channel)?;
    let payload = payload.to_vec();
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::local_feed(ctx, &channel, &payload)?)
    })
}

/// The next value a sink released, or `null` on timeout. Asynchronous: it
/// parks for the whole timeout when nothing has been released.
#[napi(ts_return_type = "Promise<NativeOutput | null>")]
pub fn local_next_output<'a>(env: &'a Env, timeout_ms: u32) -> Result<Object<'a>> {
    off_loop_building(
        env,
        context()?,
        move |ctx| Ok(veneer::local_next_output(ctx, u64::from(timeout_ms))?),
        |env, encoded| match encoded {
            Some(bytes) => {
                let output = schema::decode_output(&bytes).map_err(|e| {
                    Error::new(
                        Status::GenericFailure,
                        format!("output failed to decode: {e}"),
                    )
                })?;
                shape::sink_output(&Values::of(env), output).map(Some)
            }
            None => Ok(None),
        },
    )
}

/// Park until the graph has nothing left to do. Asynchronous, and a timeout
/// is a rejection rather than a silent success.
#[napi(ts_return_type = "Promise<void>")]
pub fn local_run_until_idle<'a>(env: &'a Env, timeout_ms: u32) -> Result<Object<'a>> {
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::local_run_until_idle(ctx, u64::from(timeout_ms))?)
    })
}

/// End the local run and release its Cells. A context holding none is a
/// no-op, so a host's close path needs no test of its own.
#[napi]
pub fn local_stop() -> Result<()> {
    veneer::local_stop(context()?);
    Ok(())
}

/// Answer one activation. Asynchronous, and this is the entry point the rule
/// exists for: under the default `DropNothing` overflow policy the routing
/// push parks until the consumer's mailbox drains, and the consumer drains
/// only when its handler runs on an event loop.
#[napi(ts_return_type = "Promise<void>")]
pub fn complete<'a>(env: &'a Env, result: Object<'a>) -> Result<Object<'a>> {
    let result = shape::result(&Values::of(*env), &result)?;
    let token = result.token;
    off_loop(env, context()?, move |ctx| {
        let verdict = veneer::complete(ctx, &result);
        crate::napi_host::release_token(token);
        Ok(verdict?)
    })
}

/// Abandon a polled activation: re-hand its untouched items and release its
/// cell. Synchronous by design — the answer guard runs it from a `finally`
/// and from a dying worker's cleanup, where a promise would be one more thing
/// that can be dropped.
#[napi]
pub fn abandon(token: BigInt) -> Result<()> {
    let ctx = context()?;
    let token = from_big("token", &token)?;
    crate::napi_host::release_token(token);
    Ok(veneer::abandon(ctx, token)?)
}

/// Wake every blocked poller and stop the runner loop.
#[napi]
pub fn shutdown() -> Result<()> {
    veneer::shutdown(context()?);
    Ok(())
}

/// Request a spawn from the live activation `token`; answers the handle number
/// at once. An empty `id` asks the controller to generate one. Synchronous:
/// the request never waits.
#[napi]
pub fn spawn_request(
    token: BigInt,
    factory_id: String,
    id: String,
    payload: Buffer,
    if_running: String,
    replay: bool,
    offset: Option<BigInt>,
) -> Result<BigInt> {
    let ctx = context()?;
    let token = from_big("token", &token)?;
    let offset = offset.map(|o| from_big("offset", &o)).transpose()?;
    let factory = veneer::c_string("factory id", &factory_id)?;
    let id = veneer::c_string("id", &id)?;
    let mode = veneer::c_string("ifRunning", &if_running)?;
    let handle = veneer::spawn_request(ctx, token, &factory, &id, &payload, &mode, replay, offset)?;
    Ok(BigInt::from(handle))
}

/// Send a part of the invocation of the live activation `token`'s work item
/// `item`. Synchronous: a part never waits.
#[napi]
pub fn part(token: BigInt, item: u32, payload: Buffer) -> Result<()> {
    let ctx = context()?;
    let token = from_big("token", &token)?;
    Ok(veneer::part(ctx, token, item, &payload)?)
}

/// What `effectBegin` says to do: `status` is `kept` (with `result`, which the
/// call returns without running its function), `run` or `unrecorded`.
#[napi(object)]
pub struct JsEffectStart {
    pub status: String,
    pub result: Option<Buffer>,
}

/// Begin `ctx.effect(name)` in the live activation `token`'s work item `item`.
/// Synchronous: a begin never waits.
#[napi]
pub fn effect_begin(token: BigInt, item: u32, name: String) -> Result<JsEffectStart> {
    let ctx = context()?;
    let token = from_big("token", &token)?;
    let name = veneer::c_string("effect name", &name)?;
    let (status, result) = match veneer::effect_begin(ctx, token, item, &name)? {
        veneer::EffectStart::Kept(result) => ("kept", Some(Buffer::from(result))),
        veneer::EffectStart::Run => ("run", None),
        veneer::EffectStart::Unrecorded => ("unrecorded", None),
    };
    Ok(JsEffectStart {
        status: status.to_string(),
        result,
    })
}

/// Keep the encoded result of the function a `run` begin ran: resolves `null`
/// to return the call's own result, or with the result the controller kept
/// first. Asynchronous: it waits for the controller.
#[napi(ts_return_type = "Promise<Buffer | null>")]
pub fn effect_end<'a>(
    env: &'a Env,
    token: BigInt,
    item: u32,
    name: String,
    payload: Buffer,
) -> Result<Object<'a>> {
    let token = from_big("token", &token)?;
    let name = veneer::c_string("effect name", &name)?;
    let payload = payload.to_vec();
    off_loop_building(
        env,
        context()?,
        move |ctx| Ok(veneer::effect_end(ctx, token, item, &name, &payload)?),
        |_, first| Ok(first.map(Buffer::from)),
    )
}

/// End a begun effect without keeping anything. Synchronous.
#[napi]
pub fn effect_release(token: BigInt, item: u32, name: String) -> Result<()> {
    let ctx = context()?;
    let name = veneer::c_string("effect name", &name)?;
    veneer::effect_release(ctx, from_big("token", &token)?, item, &name);
    Ok(())
}

/// A spawn handle's answer as JSON if it has arrived, or `null`. Synchronous:
/// the read it makes has a timeout of zero, which never waits.
#[napi]
pub fn spawn_try_result(handle: BigInt) -> Result<Option<String>> {
    let handle = from_big("handle", &handle)?;
    Ok(veneer::spawn_result(context()?, handle, 0)?)
}

/// Wait for a spawn handle's answer, to the core's bound for the request: its
/// JSON. Asynchronous: the read parks until the answer or the deadline.
#[napi(ts_return_type = "Promise<string | null>")]
pub fn spawn_wait<'a>(env: &'a Env, handle: BigInt) -> Result<Object<'a>> {
    let handle = from_big("handle", &handle)?;
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::spawn_result(
            ctx,
            handle,
            crate::FLZ_WAIT_CORE_BOUND,
        )?)
    })
}

/// Administer the namespace this connection proved; resolves with the
/// published function's answer as JSON. One export for the whole surface, so a
/// further verb is a JavaScript function and no native work. Asynchronous: the
/// ABI call waits up to thirty seconds.
#[napi(ts_return_type = "Promise<string>")]
pub fn admin_call<'a>(env: &'a Env, verb: String, args: String) -> Result<Object<'a>> {
    let verb = veneer::c_string("verb", &verb)?;
    let args = veneer::c_string("args", &args)?;
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::admin_call(ctx, &verb, &args)?)
    })
}

/// Send one message, through the controller or locally, answering as JSON:
/// the verdict, or `null` for a local send. Asynchronous: the controller's
/// answer takes a round trip, and a local send parks while the consumer's
/// mailbox is full, which drains only when a handler runs on an event loop.
#[napi(ts_return_type = "Promise<string>")]
pub fn send_message<'a>(
    env: &'a Env,
    relay: String,
    channel: String,
    message: Buffer,
    msg_id: Option<String>,
    key: Option<String>,
    local: bool,
) -> Result<Object<'a>> {
    let relay = veneer::c_string("relay", &relay)?;
    let channel = veneer::c_string("entry channel", &channel)?;
    let msg_id = veneer::c_string("message id", msg_id.as_deref().unwrap_or_default())?;
    let key = veneer::c_string("key", key.as_deref().unwrap_or_default())?;
    let message = message.to_vec();
    off_loop(env, context()?, move |ctx| {
        Ok(veneer::send_message(
            ctx, &relay, &channel, &message, &msg_id, &key, local,
        )?)
    })
}

/// The ids of the relay instances bound on this runner.
#[napi]
pub fn relays() -> Result<Vec<String>> {
    Ok(veneer::relays(context()?)?)
}

/// The core's monotonic clock in nanoseconds.
#[napi]
pub fn monotonic_nanos() -> BigInt {
    BigInt::from(crate::flz_core_monotonic_nanos())
}

/// A knob's text parsed by the core's rule for `kind`; `null` when it is no
/// value of that kind.
#[napi]
pub fn knob(kind: String, raw: String) -> Result<Option<i64>> {
    Ok(veneer::knob(&kind, &raw)?)
}

/// The JSON error document of `code` with its details filled from
/// `details_json`, rendered by the one Rust renderer so a refusal the SDK
/// makes itself reads exactly as the core's and the controller's own.
#[napi]
pub fn error_document(code: String, details_json: String) -> Result<String> {
    crate::render_error_document(&code, &details_json).map_err(|e| Refusal::Shape(e).into())
}

/// Read a `Response` channel payload with the core's decoder into `out`, at
/// least as long as the payload; never waits. `parts` receives `[target
/// length, request length, result length, created, answered]`.
#[napi]
pub fn response_decode(
    payload: &[u8],
    mut out: Uint8ArraySlice<'_>,
    mut parts: Uint32ArraySlice<'_>,
) -> Result<()> {
    let mut decoded = [0; 5];
    // SAFETY: JavaScript runs nothing while this synchronous call holds them.
    let (out, parts) = unsafe { (out.as_mut(), parts.as_mut()) };
    veneer::response_into(payload, out, &mut decoded)?;
    for (slot, part) in parts.iter_mut().zip(decoded) {
        *slot = part as u32;
    }
    Ok(())
}

/// The context's last recorded error, or `null`.
#[napi]
pub fn last_error() -> Option<String> {
    let ptr = CONTEXT.load(Ordering::Acquire);
    if ptr.is_null() {
        return None;
    }
    veneer::last_error(CtxPtr::of(ptr))
}

/// Register the host's log callback: the one host function native threads
/// ever call, for this host's own diagnostics.
#[napi]
pub fn set_log_callback(callback: Option<Function<crate::napi_host::JsLogLine, ()>>) -> Result<()> {
    crate::napi_host::set_log_callback(callback)
}

/// One exported function, and the C ABI entry point behind it.
#[napi(object)]
pub struct JsNativeExport {
    /// The JavaScript name.
    pub name: String,
    /// The C ABI entry point it reaches, or `null` for host bookkeeping that
    /// reaches none.
    pub abi: Option<String>,
    /// Whether calling this export can block. Every one of these is a promise.
    pub blocking: bool,
}

/// Every function this addon exports, with the C ABI entry point behind it:
/// the rows of [`crate::veneer::SURFACE`] the glue exports, spelled by
/// `spelled`, then the host's own exports.
///
/// Two properties are asserted against this table rather than reviewed, so
/// neither can lapse by omission when an export is added later:
///
/// * the veneer adds no ABI surface — every export names an existing entry
///   point or is host bookkeeping that reaches none;
/// * no blocking entry point is synchronously reachable — `poll` and the
///   pool's supervisor are absent from the exports entirely, and every export
///   marked blocking returns a promise.
#[napi]
pub fn native_surface() -> Vec<JsNativeExport> {
    let veneer = crate::veneer::glue_entries().flat_map(spelled);
    let host = HOST_EXPORTS
        .iter()
        .map(|&(name, abi, blocking)| export(name, abi, blocking));
    veneer.chain(host).collect()
}

/// How JavaScript spells a surface entry: in camel case, with the event-loop
/// rule applied. `poll` and the pool entries are never exported (the native
/// host polls and governs its own fetchers), nor the notice queue (Node's
/// notices reach its log callback), and the spawn result read is two exports,
/// one per timeout.
fn spelled(entry: &crate::veneer::Entry) -> Vec<JsNativeExport> {
    match entry.name {
        "poll" | "pool_open" | "pool_supervise" | "pool_left" | "take_notices" => Vec::new(),
        // A read that always passes a timeout of zero never waits.
        "spawn_result" => vec![
            export("spawnTryResult", Some(entry.abi), false),
            export("spawnWait", Some(entry.abi), true),
        ],
        _ => vec![export(&entry.camel_name(), Some(entry.abi), entry.blocking)],
    }
}

fn export(name: &str, abi: Option<&str>, blocking: bool) -> JsNativeExport {
    JsNativeExport {
        name: name.to_string(),
        abi: abi.map(str::to_string),
        blocking,
    }
}

/// The host's own exports: `(name, entry point it reaches, blocking)`.
const HOST_EXPORTS: &[(&str, Option<&str>, bool)] = &[
    ("setLogCallback", None, false),
    // The host's threads. `startHost` is how `flz_core_poll` is reached at
    // all: it is driven from native fetchers and never exported, because an
    // event loop inside a blocking poll is an event loop running nothing else.
    ("startHost", Some("flz_core_poll"), false),
    ("stopFetching", Some("flz_core_poll"), false),
    ("stopHost", Some("flz_core_poll"), true),
    ("registerDispatch", None, false),
    ("unregisterDispatch", None, false),
    ("dispatchLoopCount", None, false),
    ("hostStats", None, false),
    ("setHostDrainedCallback", None, false),
    ("nativeSurface", None, false),
];
