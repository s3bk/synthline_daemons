//! Python bindings for the messaging daemon wire protocol.
//!
//! Builds as the extension module `synthline_daemons`:
//!
//! ```text
//! synthline_daemons.Client(socket_path, timeout=30.0)
//! synthline_daemons.AsyncClient(socket_path, timeout=None)
//! ```
//!
//! Both speak the same Unix-socket, length-prefixed postcard protocol as
//! the Rust side: requests are encoded with `messaging_protocol::encode_frame`
//! and replies are matched back to their request id by a reader thread. Pushes
//! (`chat_push`, `connection_push`) and connection-level errors are queued and
//! returned by `recv()` / `poll()`.
//!
//! `Client` is synchronous (each call blocks with the GIL released).
//! `AsyncClient` returns an `asyncio.Future` from every request method. The
//! daemon queues sends per chat, paces them and retries them on rate-limit
//! errors, so the future of a send resolves when the message actually went
//! out.

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use messaging_protocol::{
    Attachment, Envelope, MAX_FRAME, MENTION_PLACEHOLDER, Mention, PROTOCOL_VERSION, ReceiptKind,
    Reply, Request, TokenUsage, encode_frame, extract_mentions as protocol_extract_mentions,
    reposition_placeholders,
};
use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use serde_json::{Value, json};

create_exception!(
    synthline_daemons,
    DaemonError,
    PyRuntimeError,
    "A messaging daemon could not be reached or answered a request with an error."
);

struct Shared {
    writer: Mutex<Option<UnixStream>>,
    pending: Mutex<HashMap<u64, mpsc::Sender<Reply>>>,
    events: Mutex<VecDeque<Value>>,
    event_cv: Condvar,
    connected: AtomicBool,
}

fn validate_timeout(timeout: f64) -> PyResult<()> {
    if !timeout.is_finite() || timeout < 0.0 {
        return Err(PyValueError::new_err(
            "timeout must be a finite number >= 0",
        ));
    }
    Ok(())
}

fn read_reply(stream: &mut UnixStream) -> std::io::Result<Option<Reply>> {
    let mut len = [0u8; 4];
    match stream.read_exact(&mut len) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("frame of {len} bytes exceeds {MAX_FRAME}"),
        ));
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    postcard::from_bytes::<Reply>(&body)
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Turn an externally tagged push value `{"inbound": {...}}` into
/// `{"type": "chat_push", "kind": "inbound", "data": {...}}`.
fn tagged_event(kind_type: &str, value: Value) -> Option<Value> {
    match value {
        Value::Object(map) => {
            let (kind, data) = map.into_iter().next()?;
            Some(json!({"type": kind_type, "kind": kind, "data": data}))
        }
        other => Some(json!({"type": kind_type, "kind": other, "data": null})),
    }
}

fn push_events(shared: &Arc<Shared>, events: Vec<Value>) {
    if events.is_empty() {
        return;
    }
    let mut queue = shared.events.lock().unwrap();
    queue.extend(events);
    shared.event_cv.notify_all();
}

fn dispatch_reply(shared: &Arc<Shared>, reply: Reply) {
    if reply.id != 0 {
        if let Some(tx) = shared.pending.lock().unwrap().remove(&reply.id) {
            let _ = tx.send(reply);
        }
        return;
    }
    let mut events = Vec::new();
    if let Some(cp) = reply.chat_push {
        if let Ok(v) = serde_json::to_value(cp) {
            events.extend(tagged_event("chat_push", v));
        }
    }
    if let Some(cp) = reply.connection_push {
        if let Ok(v) = serde_json::to_value(cp) {
            events.extend(tagged_event("connection_push", v));
        }
    }
    if let Some(err) = reply.error {
        events.push(json!({"type": "error", "error": err}));
    }
    push_events(shared, events);
}

fn reader_loop(mut stream: UnixStream, shared: Arc<Shared>) {
    let reason = loop {
        match read_reply(&mut stream) {
            Ok(Some(reply)) => dispatch_reply(&shared, reply),
            Ok(None) => break "daemon closed the connection".to_string(),
            Err(e) => break format!("read from daemon: {e}"),
        }
    };
    shared.connected.store(false, Ordering::SeqCst);
    // Fail every waiter instead of letting it hang until its timeout.
    shared.pending.lock().unwrap().clear();
    shared.writer.lock().unwrap().take();
    push_events(
        &shared,
        vec![json!({"type": "disconnected", "error": reason})],
    );
}

fn array_to_bytes(arr: &[Value]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(arr.len());
    for v in arr {
        let n = v.as_u64()?;
        out.push(u8::try_from(n).ok()?);
    }
    Some(out)
}

fn py_to_json(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    if obj.is_none() {
        return Ok(Value::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(v) = obj.extract::<i64>() {
            return Ok(Value::from(v));
        }
        if let Ok(v) = obj.extract::<u64>() {
            return Ok(Value::from(v));
        }
        return Err(PyValueError::new_err("integer out of range for JSON"));
    }
    if obj.is_instance_of::<PyFloat>() {
        let f = obj.extract::<f64>()?;
        return serde_json::Number::from_f64(f)
            .map(Value::Number)
            .ok_or_else(|| PyValueError::new_err("non-finite float is not valid JSON"));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(Value::String(s.to_cow()?.into_owned()));
    }
    if let Ok(b) = obj.cast::<PyBytes>() {
        return Ok(Value::Array(
            b.as_bytes().iter().map(|&x| Value::from(x)).collect(),
        ));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut arr = Vec::with_capacity(list.len());
        for item in list.iter() {
            arr.push(py_to_json(&item)?);
        }
        return Ok(Value::Array(arr));
    }
    if let Ok(tuple) = obj.cast::<PyTuple>() {
        let mut arr = Vec::with_capacity(tuple.len());
        for item in tuple.iter() {
            arr.push(py_to_json(&item)?);
        }
        return Ok(Value::Array(arr));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut map = serde_json::Map::new();
        for (k, v) in dict.iter() {
            let key = k
                .extract::<String>()
                .map_err(|_| PyTypeError::new_err("dict keys must be strings"))?;
            map.insert(key, py_to_json(&v)?);
        }
        return Ok(Value::Object(map));
    }
    let name = obj
        .get_type()
        .name()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| "object".to_string());
    Err(PyTypeError::new_err(format!(
        "cannot convert Python {name} to JSON"
    )))
}

fn json_to_py(py: Python<'_>, value: Value) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Null => py.None(),
        Value::Bool(b) => b.into_pyobject(py)?.to_owned().into_any().unbind(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_pyobject(py)?.into_any().unbind()
            } else if let Some(u) = n.as_u64() {
                u.into_pyobject(py)?.into_any().unbind()
            } else {
                n.as_f64()
                    .unwrap_or(0.0)
                    .into_pyobject(py)?
                    .into_any()
                    .unbind()
            }
        }
        Value::String(s) => PyString::new(py, &s).into_any().unbind(),
        Value::Array(arr) => {
            let list = PyList::empty(py);
            for v in arr {
                list.append(json_to_py(py, v)?)?;
            }
            list.into_any().unbind()
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                // Attachment bytes travel as a JSON number array; hand them
                // back as `bytes` where the protocol calls the field `bytes`.
                if k == "bytes"
                    && let Value::Array(ref arr) = v
                    && let Some(bytes) = array_to_bytes(arr)
                {
                    dict.set_item(k, PyBytes::new(py, &bytes))?;
                    continue;
                }
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            dict.into_any().unbind()
        }
    })
}

fn parse_mentions(obj: Option<Bound<'_, PyAny>>) -> PyResult<Vec<Mention>> {
    let Some(obj) = obj else { return Ok(Vec::new()) };
    if obj.is_none() {
        return Ok(Vec::new());
    }
    let value = py_to_json(&obj)?;
    serde_json::from_value(value)
        .map_err(|e| PyValueError::new_err(format!("invalid mention spans: {e}")))
}

fn parse_tokens(obj: Option<Bound<'_, PyAny>>) -> PyResult<Option<TokenUsage>> {
    let Some(obj) = obj else { return Ok(None) };
    if obj.is_none() {
        return Ok(None);
    }
    let value = py_to_json(&obj)?;
    if value.is_null() {
        return Ok(None);
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(|e| PyValueError::new_err(format!("invalid tokens: {e}")))
}

fn parse_attachment(obj: Option<Bound<'_, PyAny>>) -> PyResult<Option<Attachment>> {
    let Some(obj) = obj else { return Ok(None) };
    if obj.is_none() {
        return Ok(None);
    }
    let value = py_to_json(&obj)?;
    if value.is_null() {
        return Ok(None);
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(|e| PyValueError::new_err(format!("invalid attachment: {e}")))
}

fn build_request(name: &str, args: Option<&Bound<'_, PyAny>>) -> PyResult<Request> {
    let value = match args {
        Some(a) if !a.is_none() => Some(py_to_json(a)?),
        _ => None,
    };
    let empty_object = || {
        let mut map = serde_json::Map::new();
        map.insert(name.to_string(), Value::Object(serde_json::Map::new()));
        Value::Object(map)
    };
    let candidate = match value {
        // No args: a unit variant (`"ping"`), else an all-default struct
        // variant (`{"signal_link": {}}`).
        None => {
            return match serde_json::from_value::<Request>(Value::String(name.to_string())) {
                Ok(req) => Ok(req),
                Err(e) => serde_json::from_value::<Request>(empty_object()).map_err(|_| {
                    PyValueError::new_err(format!("invalid request {name:?}: {e}"))
                }),
            };
        }
        Some(Value::Object(map)) if map.is_empty() => {
            return serde_json::from_value::<Request>(empty_object())
                .or_else(|_| serde_json::from_value::<Request>(Value::String(name.to_string())))
                .map_err(|e| {
                    PyValueError::new_err(format!("invalid request {name:?}: {e}"))
                });
        }
        Some(v) => {
            let mut map = serde_json::Map::new();
            map.insert(name.to_string(), v);
            Value::Object(map)
        }
    };
    serde_json::from_value::<Request>(candidate)
        .map_err(|e| PyValueError::new_err(format!("invalid request {name:?}: {e}")))
}

fn result_of(py: Python<'_>, reply: Reply) -> PyResult<Py<PyAny>> {
    if reply.ok == Some(true) {
        json_to_py(py, reply.result.unwrap_or(Value::Null))
    } else {
        Err(DaemonError::new_err(
            reply
                .error
                .unwrap_or_else(|| "request failed".to_string()),
        ))
    }
}

fn field_of(py: Python<'_>, reply: Reply, field: &str) -> PyResult<Py<PyAny>> {
    if reply.ok == Some(true) {
        let value = reply
            .result
            .and_then(|r| r.get(field).cloned())
            .unwrap_or_else(|| Value::Array(Vec::new()));
        json_to_py(py, value)
    } else {
        Err(DaemonError::new_err(
            reply
                .error
                .unwrap_or_else(|| "request failed".to_string()),
        ))
    }
}

fn push_to_py<T: serde::Serialize>(
    py: Python<'_>,
    kind_type: &str,
    push: T,
) -> PyResult<Py<PyAny>> {
    let value = serde_json::to_value(push)
        .map_err(|e| DaemonError::new_err(format!("encode push: {e}")))?;
    let event = tagged_event(kind_type, value).unwrap_or(Value::Null);
    json_to_py(py, event)
}

fn reply_to_py(py: Python<'_>, reply: Reply) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("id", reply.id)?;
    dict.set_item("ok", reply.ok)?;
    dict.set_item("error", reply.error)?;
    dict.set_item(
        "result",
        match reply.result {
            Some(v) => json_to_py(py, v)?,
            None => py.None(),
        },
    )?;
    dict.set_item(
        "chat_push",
        match reply.chat_push {
            Some(cp) => push_to_py(py, "chat_push", cp)?,
            None => py.None(),
        },
    )?;
    dict.set_item(
        "connection_push",
        match reply.connection_push {
            Some(cp) => push_to_py(py, "connection_push", cp)?,
            None => py.None(),
        },
    )?;
    Ok(dict.into_any().unbind())
}

/// Why a pending request never got its reply.
enum WaitFailure {
    Timeout(f64),
    Closed,
}

/// Register a request as pending and write its frame to the daemon; the
/// reply arrives on the returned receiver (the reader thread routes it by
/// request id).
fn submit_frame(
    shared: &Arc<Shared>,
    id: u64,
    request: Request,
) -> Result<mpsc::Receiver<Reply>, String> {
    let envelope = Envelope { id, payload: request };
    let bytes = encode_frame(&envelope).map_err(|e| format!("encode request: {e}"))?;
    let (tx, rx) = mpsc::channel();
    shared.pending.lock().unwrap().insert(id, tx);
    let res = {
        let mut guard = shared.writer.lock().unwrap();
        match guard.as_mut() {
            Some(stream) => stream.write_all(&bytes),
            None => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "not connected",
            )),
        }
    };
    if let Err(e) = res {
        shared.pending.lock().unwrap().remove(&id);
        return Err(format!("write request: {e}"));
    }
    Ok(rx)
}

/// Wait for the reply to a request already written by [`submit_frame`].
/// `wait` is the seconds to wait, or None to wait until the daemon answers
/// or the connection ends. The GIL is released while waiting.
fn await_reply(
    py: Python<'_>,
    shared: &Arc<Shared>,
    id: u64,
    rx: mpsc::Receiver<Reply>,
    wait: Option<f64>,
) -> PyResult<Reply> {
    let outcome = py.detach(move || match wait {
        Some(secs) => rx.recv_timeout(Duration::from_secs_f64(secs)).map_err(|e| match e {
            RecvTimeoutError::Timeout => WaitFailure::Timeout(secs),
            RecvTimeoutError::Disconnected => WaitFailure::Closed,
        }),
        None => rx.recv().map_err(|_| WaitFailure::Closed),
    });
    match outcome {
        Ok(reply) => Ok(reply),
        Err(WaitFailure::Timeout(secs)) => {
            shared.pending.lock().unwrap().remove(&id);
            Err(DaemonError::new_err(format!(
                "request timed out after {secs}s"
            )))
        }
        Err(WaitFailure::Closed) => Err(DaemonError::new_err("daemon connection closed")),
    }
}

/// Wait for the next queued push, with the GIL released.
fn wait_event(
    py: Python<'_>,
    shared: &Arc<Shared>,
    timeout: Option<f64>,
) -> PyResult<Option<Value>> {
    if let Some(t) = timeout {
        validate_timeout(t)?;
    }
    let shared = shared.clone();
    let event = py.detach(move || {
        let deadline = timeout.map(|t| Instant::now() + Duration::from_secs_f64(t));
        let mut queue = shared.events.lock().unwrap();
        loop {
            if let Some(v) = queue.pop_front() {
                return Some(v);
            }
            if !shared.connected.load(Ordering::SeqCst) {
                return None;
            }
            match deadline {
                None => {
                    queue = shared.event_cv.wait(queue).unwrap();
                }
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return None;
                    }
                    let (next, _) = shared
                        .event_cv
                        .wait_timeout(queue, deadline - now)
                        .unwrap();
                    queue = next;
                }
            }
        }
    });
    Ok(event)
}

/// A client for one messaging daemon's Unix socket.
///
/// Requests are synchronous: each method blocks until the daemon answers (or
/// `timeout` elapses) while releasing the Python GIL. Unsolicited pushes are
/// queued; read them with `recv()` or `poll()`.
///
/// The daemon paces outbound sends per chat and retries them on rate-limit
/// errors, so a `send_text` or `send_media` reply (and a successful return)
/// arrives only once the message actually went out. Give the timeout room
/// for that when sending a burst. `AsyncClient` is the asyncio form of the
/// same client.
#[pyclass(module = "synthline_daemons")]
struct Client {
    shared: Arc<Shared>,
    next_id: AtomicU64,
    timeout: Mutex<f64>,
    reader: Mutex<Option<std::thread::JoinHandle<()>>>,
    socket_path: String,
}

impl Client {
    fn close_inner(&self) {
        self.shared.connected.store(false, Ordering::SeqCst);
        let stream = self.shared.writer.lock().unwrap().take();
        if let Some(stream) = stream {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
        self.shared.event_cv.notify_all();
        let handle = self.reader.lock().unwrap().take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }

    fn call_reply(
        &self,
        py: Python<'_>,
        request: Request,
        timeout: Option<f64>,
    ) -> PyResult<Reply> {
        if let Some(t) = timeout {
            validate_timeout(t)?;
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let shared = self.shared.clone();
        let shared2 = shared.clone();
        let rx = py
            .detach(move || submit_frame(&shared2, id, request))
            .map_err(DaemonError::new_err)?;
        let wait = timeout.unwrap_or_else(|| *self.timeout.lock().unwrap());
        await_reply(py, &shared, id, rx, Some(wait))
    }

    fn recv_event(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Option<Py<PyAny>>> {
        match wait_event(py, &self.shared, timeout)? {
            Some(v) => Ok(Some(json_to_py(py, v)?)),
            None => Ok(None),
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close_inner();
    }
}

#[pymethods]
impl Client {
    /// Connect to the daemon listening on the Unix socket at `socket_path`.
    ///
    /// `timeout` is the default seconds to wait for each reply.
    #[new]
    #[pyo3(signature = (socket_path, timeout=30.0))]
    fn new(socket_path: String, timeout: f64) -> PyResult<Self> {
        validate_timeout(timeout)?;
        let stream = UnixStream::connect(&socket_path)
            .map_err(|e| DaemonError::new_err(format!("connect to {socket_path}: {e}")))?;
        let reader_stream = stream
            .try_clone()
            .map_err(|e| DaemonError::new_err(format!("clone socket: {e}")))?;
        let shared = Arc::new(Shared {
            writer: Mutex::new(Some(stream)),
            pending: Mutex::new(HashMap::new()),
            events: Mutex::new(VecDeque::new()),
            event_cv: Condvar::new(),
            connected: AtomicBool::new(true),
        });
        let reader_shared = shared.clone();
        let handle = std::thread::Builder::new()
            .name("synthline-daemons-reader".to_string())
            .spawn(move || reader_loop(reader_stream, reader_shared))
            .map_err(|e| DaemonError::new_err(format!("spawn reader thread: {e}")))?;
        Ok(Self {
            shared,
            next_id: AtomicU64::new(1),
            timeout: Mutex::new(timeout),
            reader: Mutex::new(Some(handle)),
            socket_path,
        })
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc_value=None, _traceback=None))]
    fn __exit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: Option<Bound<'py, PyAny>>,
        _exc_value: Option<Bound<'py, PyAny>>,
        _traceback: Option<Bound<'py, PyAny>>,
    ) -> PyResult<bool> {
        py.detach(|| self.close_inner());
        Ok(false)
    }

    /// Close the socket and stop the reader thread. Idempotent.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.close_inner());
        Ok(())
    }

    /// Whether the daemon connection is still open.
    #[getter]
    fn connected(&self) -> bool {
        self.shared.connected.load(Ordering::SeqCst)
    }

    /// Default reply timeout, in seconds.
    #[getter]
    fn timeout(&self) -> f64 {
        *self.timeout.lock().unwrap()
    }

    #[setter]
    fn set_timeout(&self, value: f64) -> PyResult<()> {
        validate_timeout(value)?;
        *self.timeout.lock().unwrap() = value;
        Ok(())
    }

    #[getter]
    fn socket_path(&self) -> String {
        self.socket_path.clone()
    }

    /// Send a request by protocol name (`"ping"`, `"send_text"`, ...) with a
    /// dict of its args. Returns the reply's `result` (or None).
    ///
    /// Raises `DaemonError` when the daemon replies `ok=false`.
    #[pyo3(signature = (name, args=None, timeout=None))]
    fn call<'py>(
        &self,
        py: Python<'py>,
        name: String,
        args: Option<Bound<'py, PyAny>>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = build_request(&name, args.as_ref())?;
        let reply = self.call_reply(py, request, timeout)?;
        result_of(py, reply)
    }

    /// Like `call()`, but returns the whole reply as a dict:
    /// `{"id", "ok", "error", "result", "chat_push", "connection_push"}`.
    /// Does not raise on `ok=false`.
    #[pyo3(signature = (name, args=None, timeout=None))]
    fn call_raw<'py>(
        &self,
        py: Python<'py>,
        name: String,
        args: Option<Bound<'py, PyAny>>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = build_request(&name, args.as_ref())?;
        let reply = self.call_reply(py, request, timeout)?;
        reply_to_py(py, reply)
    }

    /// Handshake: returns `{"pong": true, "backend": ..., "protocol": ...,
    /// "link": ..., "aci": ...}`.
    fn ping(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let reply = self.call_reply(py, Request::Ping, None)?;
        result_of(py, reply)
    }

    /// Send a text message. Returns `{"message_id": "..."}`.
    ///
    /// `mentions` is a list of wire-form ids to @-mention. `mention_spans`
    /// is a list of `{"start", "len", "id", "is_self"}` positioned at
    /// U+FFFC placeholders in `text` (as returned by `extract_mentions()`);
    /// their offsets are re-derived from the placeholders before sending.
    #[pyo3(signature = (chat, text, reply_to=None, mentions=None, mention_spans=None, tokens=None, status=false))]
    fn send_text<'py>(
        &self,
        py: Python<'py>,
        chat: String,
        text: String,
        reply_to: Option<String>,
        mentions: Option<Vec<String>>,
        mention_spans: Option<Bound<'py, PyAny>>,
        tokens: Option<Bound<'py, PyAny>>,
        status: bool,
    ) -> PyResult<Py<PyAny>> {
        let spans = parse_mentions(mention_spans)?;
        let mention_spans = if spans.is_empty() {
            spans
        } else {
            reposition_placeholders(&text, &spans)
        };
        let request = Request::SendText {
            chat,
            text,
            reply_to,
            mentions: mentions.unwrap_or_default(),
            mention_spans,
            tokens: parse_tokens(tokens)?,
            status,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// Send text and/or attachments.
    ///
    /// Each attachment is a dict: `mime` (required), `data` (bytes),
    /// `filename`, `path`, `voice_note`, `duration_secs`, `waveform`.
    #[pyo3(signature = (chat, attachments, text=String::new(), reply_to=None, tokens=None))]
    fn send_media<'py>(
        &self,
        py: Python<'py>,
        chat: String,
        attachments: Bound<'py, PyAny>,
        text: String,
        reply_to: Option<String>,
        tokens: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let attachments: Vec<Attachment> = serde_json::from_value(py_to_json(&attachments)?)
            .map_err(|e| PyValueError::new_err(format!("invalid attachments: {e}")))?;
        let request = Request::SendMedia {
            chat,
            text,
            attachments,
            reply_to,
            tokens: parse_tokens(tokens)?,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    fn edit_text(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        text: String,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::EditText { chat, target, text };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    fn delete(&self, py: Python<'_>, chat: String, target: String) -> PyResult<Py<PyAny>> {
        let request = Request::Delete { chat, target };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// List the groups the daemon's account belongs to (list of dicts).
    fn list_groups(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let reply = self.call_reply(py, Request::ListGroups, None)?;
        field_of(py, reply, "groups")
    }

    fn create_group(
        &self,
        py: Python<'_>,
        name: String,
        members: Vec<String>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::CreateGroup { name, members };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    fn join_group(&self, py: Python<'_>, invite: String) -> PyResult<Py<PyAny>> {
        let request = Request::JoinGroup { invite };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    fn quit_group(&self, py: Python<'_>, chat: String) -> PyResult<Py<PyAny>> {
        let request = Request::QuitGroup { chat };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    #[pyo3(signature = (chat, target, emoji, target_author=None, remove=false))]
    fn send_reaction(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        emoji: String,
        target_author: Option<String>,
        remove: bool,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::SendReaction {
            chat,
            target,
            target_author,
            emoji,
            remove,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// Create a poll in `chat`; signal only. Returns `{"message_id": "..."}`,
    /// the poll id a vote quotes as `target`.
    #[pyo3(signature = (chat, question, options, allow_multiple=false))]
    fn create_poll(
        &self,
        py: Python<'_>,
        chat: String,
        question: String,
        options: Vec<String>,
        allow_multiple: bool,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::CreatePoll {
            chat,
            question,
            options,
            allow_multiple,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// Vote on a poll; signal only. `options` are 0-based option indexes; an
    /// empty list clears this voter's vote.
    #[pyo3(signature = (chat, target, options, target_author=None, vote_count=None))]
    fn vote_poll(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        options: Vec<u32>,
        target_author: Option<String>,
        vote_count: Option<u32>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::VotePoll {
            chat,
            target,
            target_author,
            options,
            vote_count,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// End a poll so no further votes land; signal only.
    #[pyo3(signature = (chat, target, target_author=None))]
    fn terminate_poll(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        target_author: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::TerminatePoll {
            chat,
            target,
            target_author,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// `kind` is `"delivery"`, `"read"` or `"viewed"`.
    fn send_receipt(
        &self,
        py: Python<'_>,
        chat: String,
        kind: String,
        targets: Vec<String>,
    ) -> PyResult<Py<PyAny>> {
        let kind: ReceiptKind = serde_json::from_value(Value::String(kind.clone())).map_err(|_| {
            PyValueError::new_err(format!(
                "invalid receipt kind {kind:?} (expected delivery, read or viewed)"
            ))
        })?;
        let request = Request::SendReceipt {
            chat,
            kind,
            targets,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// Set the account's own Signal profile. `avatar`, when given, is an
    /// attachment dict with image bytes in `data`. Returns `{"changed": ...}`.
    #[pyo3(signature = (given_name, family_name=None, about=None, emoji=None, avatar=None))]
    fn set_profile<'py>(
        &self,
        py: Python<'py>,
        given_name: String,
        family_name: Option<String>,
        about: Option<String>,
        emoji: Option<String>,
        avatar: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::SetProfile {
            given_name,
            family_name,
            about,
            emoji,
            avatar: parse_attachment(avatar)?,
        };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// Read the account's own profile as a dict.
    fn get_profile(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let reply = self.call_reply(py, Request::GetProfile, None)?;
        result_of(py, reply)
    }

    /// List the daemon's server-side user directory (list of dicts).
    fn list_users(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let reply = self.call_reply(py, Request::ListUsers, None)?;
        field_of(py, reply, "users")
    }

    fn lookup_username(&self, py: Python<'_>, username: String) -> PyResult<Py<PyAny>> {
        let request = Request::LookupUsername { username };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    #[pyo3(signature = (device_name=None))]
    fn signal_link(&self, py: Python<'_>, device_name: Option<String>) -> PyResult<Py<PyAny>> {
        let request = Request::SignalLink { device_name };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    fn submit_captcha(
        &self,
        py: Python<'_>,
        token: String,
        captcha: String,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::SubmitCaptcha { token, captcha };
        let reply = self.call_reply(py, request, None)?;
        result_of(py, reply)
    }

    /// Wait for the next queued push and return it as
    /// `{"type": "chat_push" | "connection_push" | "error" | "disconnected", ...}`.
    ///
    /// `timeout=None` waits until an event or disconnect; a number limits the
    /// wait and returns None on timeout.
    #[pyo3(signature = (timeout=None))]
    fn recv<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Option<Py<PyAny>>> {
        self.recv_event(py, timeout)
    }

    /// Return the next queued event if there is one, else None immediately.
    fn poll<'py>(&self, py: Python<'py>) -> PyResult<Option<Py<PyAny>>> {
        self.recv_event(py, Some(0.0))
    }
}

// ───────────────────────── asyncio client ─────────────────────────

/// What a reply becomes when its future resolves.
enum Shape {
    /// The reply's `result`; an `ok=false` reply raises `DaemonError`.
    Result,
    /// The whole reply as a dict; never raises on `ok=false`.
    Raw,
    /// One field of `result`, defaulting to an empty list.
    Field(&'static str),
}

/// The callable `asyncio` runs on an executor thread for one request already
/// written to the daemon: waits for the reply, then turns it into the
/// future's result or exception.
#[pyclass]
struct PendingCall {
    shared: Arc<Shared>,
    id: u64,
    rx: Mutex<Option<mpsc::Receiver<Reply>>>,
    wait: Option<f64>,
    shape: Shape,
}

#[pymethods]
impl PendingCall {
    fn __call__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let rx = self
            .rx
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| DaemonError::new_err("pending call already run"))?;
        let reply = await_reply(py, &self.shared, self.id, rx, self.wait)?;
        match self.shape {
            Shape::Result => result_of(py, reply),
            Shape::Raw => reply_to_py(py, reply),
            Shape::Field(field) => field_of(py, reply, field),
        }
    }
}

/// The callable `asyncio` runs on an executor thread for `recv()`/`poll()`.
#[pyclass]
struct EventWait {
    shared: Arc<Shared>,
    timeout: Option<f64>,
}

#[pymethods]
impl EventWait {
    fn __call__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        match wait_event(py, &self.shared, self.timeout)? {
            Some(v) => Ok(Some(json_to_py(py, v)?)),
            None => Ok(None),
        }
    }
}

/// The asyncio client for one messaging daemon's Unix socket.
///
/// Every request method returns an `asyncio.Future` that resolves with the
/// reply's result (or raises `DaemonError`) when the daemon answers; await it
/// or hand it to `asyncio.gather`. The future of `send_text` / `send_media` /
/// `send_reaction` resolves when the message actually went out: the daemon
/// queues sends per chat, paces them and retries them on rate-limit errors,
/// so a burst comes back slower instead of failing.
///
/// `timeout` is the seconds any one request waits for its reply. The default
/// `None` waits until the daemon answers or the connection ends, which is
/// what a paced send needs; `asyncio.wait_for(fut, n)` times one call.
#[pyclass(module = "synthline_daemons")]
struct AsyncClient {
    client: Py<Client>,
    timeout: Mutex<Option<f64>>,
}

impl AsyncClient {
    fn run_in_executor<'py>(&self, py: Python<'py>, call: Py<PyAny>) -> PyResult<Py<PyAny>> {
        let asyncio = py.import("asyncio")?;
        let loop_ = asyncio.call_method0("get_running_loop")?;
        let fut = loop_.call_method1("run_in_executor", (py.None(), call.into_bound(py)))?;
        Ok(fut.unbind())
    }

    /// Write `request` now (on the event-loop thread, so frames leave in the
    /// order the requests were made) and return a Future for its reply.
    fn submit(
        &self,
        py: Python<'_>,
        request: Request,
        timeout: Option<f64>,
        shape: Shape,
    ) -> PyResult<Py<PyAny>> {
        if let Some(t) = timeout {
            validate_timeout(t)?;
        }
        let wait = timeout.or_else(|| *self.timeout.lock().unwrap());
        let (shared, id) = {
            let client = self.client.borrow(py);
            (
                client.shared.clone(),
                client.next_id.fetch_add(1, Ordering::SeqCst),
            )
        };
        let shared2 = shared.clone();
        let rx = py
            .detach(move || submit_frame(&shared2, id, request))
            .map_err(DaemonError::new_err)?;
        let call = Py::new(
            py,
            PendingCall {
                shared,
                id,
                rx: Mutex::new(Some(rx)),
                wait,
                shape,
            },
        )?
        .into_any();
        self.run_in_executor(py, call)
    }

    fn submit_event(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Py<PyAny>> {
        if let Some(t) = timeout {
            validate_timeout(t)?;
        }
        let shared = self.client.borrow(py).shared.clone();
        let call = Py::new(py, EventWait { shared, timeout })?.into_any();
        self.run_in_executor(py, call)
    }
}

#[pymethods]
impl AsyncClient {
    /// Connect to the daemon listening on the Unix socket at `socket_path`.
    ///
    /// `timeout` is the default seconds any one request waits for its reply;
    /// None (the default) waits until the daemon answers.
    #[new]
    #[pyo3(signature = (socket_path, timeout=None))]
    fn new(py: Python<'_>, socket_path: String, timeout: Option<f64>) -> PyResult<Self> {
        if let Some(t) = timeout {
            validate_timeout(t)?;
        }
        let client = Client::new(socket_path, timeout.unwrap_or(30.0))?;
        Ok(Self {
            client: Py::new(py, client)?,
            timeout: Mutex::new(timeout),
        })
    }

    /// Close the socket and stop the reader thread. A plain call, not a
    /// future.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.client.borrow(py).close(py)
    }

    /// Whether the daemon connection is still open.
    #[getter]
    fn connected(&self, py: Python<'_>) -> bool {
        self.client.borrow(py).connected()
    }

    #[getter]
    fn socket_path(&self, py: Python<'_>) -> String {
        self.client.borrow(py).socket_path()
    }

    /// Default seconds a request waits for its reply; None waits until it
    /// arrives.
    #[getter]
    fn timeout(&self) -> Option<f64> {
        *self.timeout.lock().unwrap()
    }

    #[setter]
    fn set_timeout(&self, value: Option<f64>) -> PyResult<()> {
        if let Some(t) = value {
            validate_timeout(t)?;
        }
        *self.timeout.lock().unwrap() = value;
        Ok(())
    }

    /// Send a request by protocol name (`"ping"`, `"send_text"`, ...) with a
    /// dict of its args. The future resolves with the reply's `result` (or
    /// raises `DaemonError` when the daemon replies `ok=false`).
    #[pyo3(signature = (name, args=None, timeout=None))]
    fn call<'py>(
        &self,
        py: Python<'py>,
        name: String,
        args: Option<Bound<'py, PyAny>>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = build_request(&name, args.as_ref())?;
        self.submit(py, request, timeout, Shape::Result)
    }

    /// Like `call()`, but resolves with the whole reply dict
    /// `{"id", "ok", "error", "result", "chat_push", "connection_push"}`.
    /// Does not raise on `ok=false`.
    #[pyo3(signature = (name, args=None, timeout=None))]
    fn call_raw<'py>(
        &self,
        py: Python<'py>,
        name: String,
        args: Option<Bound<'py, PyAny>>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = build_request(&name, args.as_ref())?;
        self.submit(py, request, timeout, Shape::Raw)
    }

    /// Handshake: resolves with `{"pong": true, "backend": ..., ...}`.
    fn ping(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.submit(py, Request::Ping, None, Shape::Result)
    }

    /// Send a text message. The future resolves with `{"message_id": ...}`
    /// once the message went out.
    #[pyo3(signature = (chat, text, reply_to=None, mentions=None, mention_spans=None, tokens=None, status=false))]
    fn send_text<'py>(
        &self,
        py: Python<'py>,
        chat: String,
        text: String,
        reply_to: Option<String>,
        mentions: Option<Vec<String>>,
        mention_spans: Option<Bound<'py, PyAny>>,
        tokens: Option<Bound<'py, PyAny>>,
        status: bool,
    ) -> PyResult<Py<PyAny>> {
        let spans = parse_mentions(mention_spans)?;
        let mention_spans = if spans.is_empty() {
            spans
        } else {
            reposition_placeholders(&text, &spans)
        };
        let request = Request::SendText {
            chat,
            text,
            reply_to,
            mentions: mentions.unwrap_or_default(),
            mention_spans,
            tokens: parse_tokens(tokens)?,
            status,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// Send text and/or attachments. The future resolves once the message
    /// went out.
    #[pyo3(signature = (chat, attachments, text=String::new(), reply_to=None, tokens=None))]
    fn send_media<'py>(
        &self,
        py: Python<'py>,
        chat: String,
        attachments: Bound<'py, PyAny>,
        text: String,
        reply_to: Option<String>,
        tokens: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let attachments: Vec<Attachment> = serde_json::from_value(py_to_json(&attachments)?)
            .map_err(|e| PyValueError::new_err(format!("invalid attachments: {e}")))?;
        let request = Request::SendMedia {
            chat,
            text,
            attachments,
            reply_to,
            tokens: parse_tokens(tokens)?,
        };
        self.submit(py, request, None, Shape::Result)
    }

    fn edit_text(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        text: String,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::EditText { chat, target, text };
        self.submit(py, request, None, Shape::Result)
    }

    fn delete(&self, py: Python<'_>, chat: String, target: String) -> PyResult<Py<PyAny>> {
        let request = Request::Delete { chat, target };
        self.submit(py, request, None, Shape::Result)
    }

    /// List the groups the daemon's account belongs to (list of dicts).
    fn list_groups(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.submit(py, Request::ListGroups, None, Shape::Field("groups"))
    }

    fn create_group(
        &self,
        py: Python<'_>,
        name: String,
        members: Vec<String>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::CreateGroup { name, members };
        self.submit(py, request, None, Shape::Result)
    }

    fn join_group(&self, py: Python<'_>, invite: String) -> PyResult<Py<PyAny>> {
        let request = Request::JoinGroup { invite };
        self.submit(py, request, None, Shape::Result)
    }

    fn quit_group(&self, py: Python<'_>, chat: String) -> PyResult<Py<PyAny>> {
        let request = Request::QuitGroup { chat };
        self.submit(py, request, None, Shape::Result)
    }

    /// React to a message; the future resolves once the reaction went out.
    #[pyo3(signature = (chat, target, emoji, target_author=None, remove=false))]
    fn send_reaction(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        emoji: String,
        target_author: Option<String>,
        remove: bool,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::SendReaction {
            chat,
            target,
            target_author,
            emoji,
            remove,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// Create a poll in `chat`; signal only.
    #[pyo3(signature = (chat, question, options, allow_multiple=false))]
    fn create_poll(
        &self,
        py: Python<'_>,
        chat: String,
        question: String,
        options: Vec<String>,
        allow_multiple: bool,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::CreatePoll {
            chat,
            question,
            options,
            allow_multiple,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// Vote on a poll; signal only. `options` are 0-based option indexes; an
    /// empty list clears this voter's vote.
    #[pyo3(signature = (chat, target, options, target_author=None, vote_count=None))]
    fn vote_poll(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        options: Vec<u32>,
        target_author: Option<String>,
        vote_count: Option<u32>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::VotePoll {
            chat,
            target,
            target_author,
            options,
            vote_count,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// End a poll so no further votes land; signal only.
    #[pyo3(signature = (chat, target, target_author=None))]
    fn terminate_poll(
        &self,
        py: Python<'_>,
        chat: String,
        target: String,
        target_author: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::TerminatePoll {
            chat,
            target,
            target_author,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// `kind` is `"delivery"`, `"read"` or `"viewed"`.
    fn send_receipt(
        &self,
        py: Python<'_>,
        chat: String,
        kind: String,
        targets: Vec<String>,
    ) -> PyResult<Py<PyAny>> {
        let kind: ReceiptKind = serde_json::from_value(Value::String(kind.clone())).map_err(|_| {
            PyValueError::new_err(format!(
                "invalid receipt kind {kind:?} (expected delivery, read or viewed)"
            ))
        })?;
        let request = Request::SendReceipt {
            chat,
            kind,
            targets,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// Set the account's own Signal profile.
    #[pyo3(signature = (given_name, family_name=None, about=None, emoji=None, avatar=None))]
    fn set_profile<'py>(
        &self,
        py: Python<'py>,
        given_name: String,
        family_name: Option<String>,
        about: Option<String>,
        emoji: Option<String>,
        avatar: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::SetProfile {
            given_name,
            family_name,
            about,
            emoji,
            avatar: parse_attachment(avatar)?,
        };
        self.submit(py, request, None, Shape::Result)
    }

    /// Read the account's own profile as a dict.
    fn get_profile(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.submit(py, Request::GetProfile, None, Shape::Result)
    }

    /// List the daemon's server-side user directory (list of dicts).
    fn list_users(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.submit(py, Request::ListUsers, None, Shape::Field("users"))
    }

    fn lookup_username(&self, py: Python<'_>, username: String) -> PyResult<Py<PyAny>> {
        let request = Request::LookupUsername { username };
        self.submit(py, request, None, Shape::Result)
    }

    #[pyo3(signature = (device_name=None))]
    fn signal_link(&self, py: Python<'_>, device_name: Option<String>) -> PyResult<Py<PyAny>> {
        let request = Request::SignalLink { device_name };
        self.submit(py, request, None, Shape::Result)
    }

    fn submit_captcha(
        &self,
        py: Python<'_>,
        token: String,
        captcha: String,
    ) -> PyResult<Py<PyAny>> {
        let request = Request::SubmitCaptcha { token, captcha };
        self.submit(py, request, None, Shape::Result)
    }

    /// Future for the next queued push, as
    /// `{"type": "chat_push" | "connection_push" | "error" | "disconnected", ...}`.
    ///
    /// `timeout=None` waits until an event or disconnect; a number limits the
    /// wait and resolves with None on timeout.
    #[pyo3(signature = (timeout=None))]
    fn recv(&self, py: Python<'_>, timeout: Option<f64>) -> PyResult<Py<PyAny>> {
        self.submit_event(py, timeout)
    }

    /// Future for the next queued event, or None at once if there is none.
    fn poll(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.submit_event(py, Some(0.0))
    }
}

/// Turn `<mention user="ID"/>` tags into U+FFFC placeholders: returns the
/// rewritten text and the list of mention-span dicts for `send_text()`.
#[pyfunction]
fn extract_mentions(py: Python<'_>, text: String) -> PyResult<(String, Py<PyAny>)> {
    let (out, spans) = protocol_extract_mentions(&text);
    let spans_value = serde_json::to_value(&spans)
        .map_err(|e| DaemonError::new_err(format!("encode mentions: {e}")))?;
    Ok((out, json_to_py(py, spans_value)?))
}

#[pymodule]
fn synthline_daemons(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("PROTOCOL_VERSION", PROTOCOL_VERSION)?;
    m.add("MENTION_PLACEHOLDER", MENTION_PLACEHOLDER.to_string())?;
    m.add("DaemonError", m.py().get_type::<DaemonError>())?;
    m.add_class::<Client>()?;
    m.add_class::<AsyncClient>()?;
    m.add_function(wrap_pyfunction!(extract_mentions, m)?)?;
    Ok(())
}
