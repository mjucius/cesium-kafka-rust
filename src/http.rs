//! A deliberately small HTTP server for metrics and health: GET only, four fixed paths, one
//! request per connection, and hard limits on size, time and connections.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const REQUEST_MAX_BYTES: usize = 8 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);
const CONNECTIONS_MAX: usize = 32;

pub struct Response {
    pub status: u16,
    pub json: bool,
    pub body: String,
}

impl Response {
    pub fn json(status: u16, body: impl Into<String>) -> Self {
        Response { status, json: true, body: body.into() }
    }
}

/// Answers requests for known paths. `None` is a 404.
pub type Handler = dyn Fn(&str) -> Option<Response> + Send + Sync;

/// Binds and starts serving in the background until the process exits.
pub fn serve(address: &str, port: u16, handler: Arc<Handler>) -> io::Result<SocketAddr> {
    let listener = TcpListener::bind((address, port))?;
    let bound = listener.local_addr()?;
    let open = Arc::new(AtomicUsize::new(0));
    std::thread::Builder::new().name("cesium-http".into()).stack_size(128 << 10).spawn(move || {
        loop {
            let Ok((stream, _)) = listener.accept() else {
                // Out of file descriptors, most likely. Do not spin.
                std::thread::sleep(Duration::from_millis(100));
                continue;
            };
            if open.fetch_add(1, Ordering::SeqCst) >= CONNECTIONS_MAX {
                open.fetch_sub(1, Ordering::SeqCst);
                continue;
            }
            let (handler, slot) = (handler.clone(), Slot(open.clone()));
            let thread = std::thread::Builder::new().name("cesium-http".into()).stack_size(256 << 10);
            // If no thread can be had, dropping the closure closes the connection and frees the slot.
            let _ = thread.spawn(move || {
                let _slot = slot;
                let _ = answer(stream, &*handler);
            });
        }
    })?;
    Ok(bound)
}

struct Slot(Arc<AtomicUsize>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn answer(mut stream: TcpStream, handler: &Handler) -> io::Result<()> {
    let started = Instant::now();
    let left = || DEADLINE.checked_sub(started.elapsed()).filter(|d| !d.is_zero()).ok_or(io::ErrorKind::TimedOut);
    let mut request = Vec::new();
    let mut chunk = [0; 1024];
    let response = loop {
        if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            break route(&request[..end], handler);
        }
        if request.len() > REQUEST_MAX_BYTES {
            break Response::json(431, "{\"error\":\"request too large\"}");
        }
        stream.set_read_timeout(Some(left()?))?;
        match stream.read(&mut chunk)? {
            0 => return Ok(()),
            n => request.extend_from_slice(&chunk[..n]),
        }
    };
    let reason = match response.status {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let kind = if response.json { "application/json" } else { "text/plain; version=0.0.4" };
    let mut out = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: {kind}; charset=utf-8\r\nContent-Length: {}\r\n\
         X-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        response.status,
        response.body.len()
    );
    out.push_str(&response.body);
    let mut rest = out.as_bytes();
    while !rest.is_empty() {
        stream.set_write_timeout(Some(left()?))?;
        match stream.write(rest)? {
            0 => return Ok(()),
            n => rest = &rest[n..],
        }
    }
    Ok(())
}

fn route(head: &[u8], handler: &Handler) -> Response {
    let line = head.split(|b| *b == b'\r').next().unwrap_or_default();
    let mut parts = line.split(|b| *b == b' ');
    let (method, target) = (parts.next().unwrap_or_default(), parts.next().unwrap_or_default());
    if !parts.next().is_some_and(|v| v.starts_with(b"HTTP/1.")) {
        return Response::json(400, "{\"error\":\"bad request\"}");
    }
    if method != b"GET" {
        return Response::json(405, "{\"error\":\"method not allowed\"}");
    }
    let path = target.split(|b| *b == b'?').next().and_then(|p| std::str::from_utf8(p).ok());
    path.and_then(handler).unwrap_or_else(|| Response::json(404, "{\"error\":\"not found\"}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ask(address: SocketAddr, request: &[u8]) -> String {
        let mut s = TcpStream::connect(address).unwrap();
        s.write_all(request).unwrap();
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out
    }

    #[test]
    fn answers_only_what_it_should() {
        let handler = |path: &str| (path == "/ok").then(|| Response::json(200, "{}"));
        let address = serve("127.0.0.1", 0, Arc::new(handler)).unwrap();
        let ok = ask(address, b"GET /ok?x=1 HTTP/1.1\r\nHost: a\r\n\r\n");
        assert!(ok.starts_with("HTTP/1.1 200 OK\r\n") && ok.ends_with("\r\n\r\n{}"), "{ok}");
        assert!(ask(address, b"GET /ok/ HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 404"));
        assert!(ask(address, b"POST /ok HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 405"));
        assert!(ask(address, b"\xff\xfe\r\n\r\n").starts_with("HTTP/1.1 400"));
        let mut huge = b"GET /ok HTTP/1.1\r\nX: ".to_vec();
        huge.resize(REQUEST_MAX_BYTES + 100, b'a');
        assert!(ask(address, &huge).starts_with("HTTP/1.1 431"));
    }

    #[test]
    fn idle_connections_cannot_shut_others_out_for_long() {
        let address = serve("127.0.0.1", 0, Arc::new(|_: &str| Some(Response::json(200, "{}")))).unwrap();
        let idle: Vec<_> = (0..CONNECTIONS_MAX).map(|_| TcpStream::connect(address).unwrap()).collect();
        std::thread::sleep(Duration::from_millis(200));
        let started = Instant::now();
        while !ask(address, b"GET / HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 200") {
            assert!(started.elapsed() < DEADLINE * 2);
            std::thread::sleep(Duration::from_millis(100));
        }
        drop(idle);
    }
}
