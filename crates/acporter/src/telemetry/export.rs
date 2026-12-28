//! OTLP/HTTP protobuf export of cumulative metrics.
//!
//! The wire format is written by hand from the OpenTelemetry
//! `metrics_service.proto` field table: protobuf only, histogram
//! `bucket_counts` and `explicit_bounds` unpacked, one key per value.

use std::io::{ErrorKind, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use crate::ipc::BUILD;

pub(crate) const EXPORT_BUDGET: Duration = Duration::from_secs(5);
pub(crate) const CONNECT_BUDGET: Duration = Duration::from_secs(2);
pub(crate) const RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(2)];

const HEADER_CAP: usize = 8192;
const BODY_CAP: usize = 65536;
const FRAMING_CAP: usize = 8192;
const SERVICE_NAME: &str = "acporter";
const CONTENT_TYPE: &str = "application/x-protobuf";
const DEFAULT_PATH: &str = "/v1/metrics";

pub(crate) struct Endpoint {
    pub host: IpAddr,
    pub port: u16,
    pub path: String,
}

pub(crate) fn parse_endpoint(url: &str) -> Result<Endpoint, String> {
    const HTTP_RULE: &str = "must be an http URL on a loopback address";
    let rest = url.strip_prefix("http://").ok_or(HTTP_RULE.to_owned())?;
    if rest
        .chars()
        .any(|character| character == ' ' || character.is_control())
    {
        return Err("must not contain control characters or spaces".to_owned());
    }
    if rest.contains(['?', '#']) {
        return Err("must not contain ? or #".to_owned());
    }
    let (host, tail) = if let Some(inner) = rest.strip_prefix('[') {
        let Some(close) = inner.find(']') else {
            return Err(HTTP_RULE.to_owned());
        };
        let host = &inner[..close];
        let Some(tail) = inner[close + 1..].strip_prefix(':') else {
            return Err("must have a numeric port".to_owned());
        };
        (host, tail)
    } else {
        let Some((host, tail)) = rest.split_once(':') else {
            return Err("must have a numeric port".to_owned());
        };
        (host, tail)
    };
    let host: IpAddr = if rest.starts_with('[') {
        let parsed: Ipv6Addr = host.parse().map_err(|_| HTTP_RULE.to_owned())?;
        if !parsed.is_loopback() {
            return Err(HTTP_RULE.to_owned());
        }
        IpAddr::V6(parsed)
    } else {
        let parsed: Ipv4Addr = host.parse().map_err(|_| HTTP_RULE.to_owned())?;
        if !parsed.is_loopback() {
            return Err(HTTP_RULE.to_owned());
        }
        IpAddr::V4(parsed)
    };
    let (port_text, path) = match tail.split_once('/') {
        Some((port_text, path)) => (port_text, Some(path)),
        None => (tail, None),
    };
    let port: u16 = port_text
        .parse()
        .map_err(|_| "must have a numeric port".to_owned())?;
    if port == 0 {
        return Err("must have a nonzero port".to_owned());
    }
    let path = match path {
        None | Some("") => DEFAULT_PATH.to_owned(),
        Some(path) => format!("/{path}"),
    };
    Ok(Endpoint { host, port, path })
}

pub(crate) enum PointValue {
    Int(i64),
    Histogram {
        count: u64,
        sum: f64,
        bucket_counts: Vec<u64>,
        bounds: Vec<f64>,
    },
}

pub(crate) struct Point {
    pub attributes: Vec<(&'static str, String)>,
    pub value: PointValue,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetricKind {
    Gauge,
    Sum,
    Histogram,
}

pub(crate) struct Metric {
    pub name: &'static str,
    pub description: &'static str,
    pub unit: &'static str,
    pub kind: MetricKind,
    pub points: Vec<Point>,
}

pub(crate) struct Batch {
    pub start_unix_nano: u64,
    pub time_unix_nano: u64,
    pub metrics: Vec<Metric>,
}

#[derive(Debug)]
pub(crate) enum Response {
    Success,
    Partial { message: String },
    Rejected { status: u16 },
    Retryable { detail: String },
    Failed { detail: String },
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn push_key(out: &mut Vec<u8>, field: u32, wire: u8) {
    push_varint(out, (u64::from(field) << 3) | u64::from(wire));
}

fn push_message(out: &mut Vec<u8>, field: u32, message: &[u8]) {
    push_key(out, field, 2);
    push_varint(out, message.len() as u64);
    out.extend_from_slice(message);
}

fn push_string(out: &mut Vec<u8>, field: u32, text: &str) {
    push_message(out, field, text.as_bytes());
}

fn push_fixed64(out: &mut Vec<u8>, field: u32, value: u64) {
    push_key(out, field, 1);
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_double(out: &mut Vec<u8>, field: u32, value: f64) {
    push_fixed64(out, field, value.to_bits());
}

fn push_varint_field(out: &mut Vec<u8>, field: u32, value: u64) {
    push_key(out, field, 0);
    push_varint(out, value);
}

fn push_attribute(out: &mut Vec<u8>, field: u32, key: &str, value: &str) {
    let mut entry = Vec::new();
    push_string(&mut entry, 1, key);
    let mut any = Vec::new();
    push_string(&mut any, 1, value);
    push_message(&mut entry, 2, &any);
    push_message(out, field, &entry);
}

pub(crate) fn encode(batch: &Batch) -> Vec<u8> {
    let mut resource = Vec::new();
    push_attribute(&mut resource, 1, "service.name", SERVICE_NAME);
    push_attribute(&mut resource, 1, "service.version", BUILD);
    let mut scope = Vec::new();
    push_string(&mut scope, 1, SERVICE_NAME);
    push_string(&mut scope, 2, BUILD);
    let mut scope_metrics = Vec::new();
    push_message(&mut scope_metrics, 1, &scope);
    for metric in &batch.metrics {
        push_message(&mut scope_metrics, 2, &metric_message(batch, metric));
    }
    let mut resource_metrics = Vec::new();
    push_message(&mut resource_metrics, 1, &resource);
    push_message(&mut resource_metrics, 2, &scope_metrics);
    let mut out = Vec::new();
    push_message(&mut out, 1, &resource_metrics);
    out
}

fn metric_message(batch: &Batch, metric: &Metric) -> Vec<u8> {
    let mut out = Vec::new();
    push_string(&mut out, 1, metric.name);
    push_string(&mut out, 2, metric.description);
    push_string(&mut out, 3, metric.unit);
    match metric.kind {
        MetricKind::Gauge => {
            let mut gauge = Vec::new();
            for point in &metric.points {
                push_message(&mut gauge, 1, &number_point(batch, point));
            }
            push_message(&mut out, 5, &gauge);
        }
        MetricKind::Sum => {
            let mut sum = Vec::new();
            for point in &metric.points {
                push_message(&mut sum, 1, &number_point(batch, point));
            }
            push_varint_field(&mut sum, 2, 2);
            push_varint_field(&mut sum, 3, 1);
            push_message(&mut out, 7, &sum);
        }
        MetricKind::Histogram => {
            let mut histogram = Vec::new();
            for point in &metric.points {
                push_message(&mut histogram, 1, &histogram_point(batch, point));
            }
            push_varint_field(&mut histogram, 2, 2);
            push_message(&mut out, 9, &histogram);
        }
    }
    out
}

fn number_point(batch: &Batch, point: &Point) -> Vec<u8> {
    let PointValue::Int(value) = point.value else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (key, text) in &point.attributes {
        push_attribute(&mut out, 7, key, text);
    }
    push_fixed64(&mut out, 2, batch.start_unix_nano);
    push_fixed64(&mut out, 3, batch.time_unix_nano);
    push_fixed64(&mut out, 6, value as u64);
    out
}

fn histogram_point(batch: &Batch, point: &Point) -> Vec<u8> {
    let PointValue::Histogram {
        count,
        sum,
        bucket_counts,
        bounds,
    } = &point.value
    else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (key, text) in &point.attributes {
        push_attribute(&mut out, 9, key, text);
    }
    push_fixed64(&mut out, 2, batch.start_unix_nano);
    push_fixed64(&mut out, 3, batch.time_unix_nano);
    if *count != 0 {
        push_fixed64(&mut out, 4, *count);
    }
    if *count != 0 {
        push_double(&mut out, 5, *sum);
    }
    for entry in bucket_counts {
        push_fixed64(&mut out, 6, *entry);
    }
    for entry in bounds {
        push_double(&mut out, 7, *entry);
    }
    out
}

/// One OTLP/HTTP post. The answer is mapped onto bounded retry outcomes.
pub(crate) fn post(
    endpoint: &Endpoint,
    body: &[u8],
    budget: Duration,
    connect_budget: Duration,
) -> Response {
    let address = SocketAddr::new(endpoint.host, endpoint.port);
    let mut stream = match TcpStream::connect_timeout(&address, connect_budget) {
        Ok(stream) => stream,
        Err(error) => return transport_error(&error),
    };
    let deadline = Instant::now() + budget;
    let _ = stream.set_write_timeout(Some(budget));
    let head = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: {CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        endpoint.path,
        host_header(endpoint),
        body.len(),
    );
    if let Err(error) = stream
        .write_all(head.as_bytes())
        .and_then(|()| stream.write_all(body))
    {
        return transport_error(&error);
    }
    let mut raw: Vec<u8> = Vec::with_capacity(1024);
    let mut buffer = [0u8; 2048];
    let split = loop {
        if let Some(index) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
        if raw.len() > HEADER_CAP {
            return Response::Failed {
                detail: "header too large".into(),
            };
        }
        match read_step(&mut stream, deadline, &mut buffer, &mut raw) {
            Ok(true) => {
                return Response::Retryable {
                    detail: "unexpected eof".into(),
                };
            }
            Ok(false) => continue,
            Err(response) => return response,
        }
    };
    let head = str::from_utf8(&raw[..split]).ok();
    let status = head
        .and_then(|head| head.lines().next())
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok());
    let Some(status) = status else {
        return Response::Failed {
            detail: "malformed status line".into(),
        };
    };
    let chunked = head.is_some_and(transfer_encoding_chunked);
    let declared = head.and_then(content_length);
    let answer = if chunked {
        match read_chunked(&mut stream, deadline, &mut buffer, &raw[split..]) {
            Ok(answer) => answer,
            Err(BodyError::Transport(response)) => return body_transport_error(status, response),
            Err(BodyError::TooLarge) => {
                return Response::Failed {
                    detail: "body too large".into(),
                };
            }
            Err(BodyError::Malformed) => {
                return body_status_error(status, "malformed chunked body");
            }
            Err(BodyError::Eof) => return body_status_error(status, "premature eof"),
        }
    } else if let Some(declared) = declared {
        if declared > BODY_CAP {
            return Response::Failed {
                detail: "body too large".into(),
            };
        }
        let mut answer = raw[split..].to_vec();
        loop {
            if answer.len() >= declared {
                answer.truncate(declared);
                break;
            }
            match read_step(&mut stream, deadline, &mut buffer, &mut answer) {
                Ok(true) => return body_status_error(status, "premature eof"),
                Ok(false) => continue,
                Err(response) => return body_transport_error(status, response),
            }
        }
        answer
    } else {
        let mut answer = raw[split..].to_vec();
        loop {
            if answer.len() > BODY_CAP {
                return Response::Failed {
                    detail: "body too large".into(),
                };
            }
            match read_step(&mut stream, deadline, &mut buffer, &mut answer) {
                Ok(true) => break,
                Ok(false) => continue,
                Err(response) => return body_transport_error(status, response),
            }
        }
        answer
    };
    match status {
        200 if answer.is_empty() => Response::Success,
        200 => decode_200(&answer),
        429 | 500..=599 => Response::Retryable {
            detail: format!("status {status}"),
        },
        status => Response::Rejected { status },
    }
}

enum BodyError {
    Transport(Response),
    TooLarge,
    Malformed,
    Eof,
}

enum LineScan {
    Found(usize),
    NeedMore,
    Malformed,
}

fn body_status_error(status: u16, detail: &str) -> Response {
    match status {
        200 => Response::Failed {
            detail: detail.to_owned(),
        },
        429 | 500..=599 => Response::Retryable {
            detail: format!("status {status}"),
        },
        status => Response::Rejected { status },
    }
}

fn body_transport_error(status: u16, response: Response) -> Response {
    let detail = match response {
        Response::Retryable { detail } | Response::Failed { detail } => detail,
        response => return response,
    };
    body_status_error(status, &detail)
}

fn read_chunked(
    stream: &mut TcpStream,
    deadline: Instant,
    buffer: &mut [u8],
    initial: &[u8],
) -> Result<Vec<u8>, BodyError> {
    let mut encoded = initial.to_vec();
    let mut decoded = Vec::new();
    let mut pos = 0usize;
    let mut framing = 0usize;
    loop {
        let line_end = chunk_line(stream, deadline, buffer, &mut encoded, pos)?;
        framing = framing
            .checked_add(line_end - pos + 2)
            .ok_or(BodyError::TooLarge)?;
        if framing > FRAMING_CAP {
            return Err(BodyError::TooLarge);
        }
        let size = chunk_size(&encoded[pos..line_end]).ok_or(BodyError::Malformed)?;
        pos = line_end + 2;
        if size == 0 {
            loop {
                let trailer_end = chunk_line(stream, deadline, buffer, &mut encoded, pos)?;
                framing = framing
                    .checked_add(trailer_end - pos + 2)
                    .ok_or(BodyError::TooLarge)?;
                if framing > FRAMING_CAP {
                    return Err(BodyError::TooLarge);
                }
                let empty = trailer_end == pos;
                pos = trailer_end + 2;
                if empty {
                    return Ok(decoded);
                }
            }
        }
        let size = usize::try_from(size).map_err(|_| BodyError::TooLarge)?;
        if size > BODY_CAP || decoded.len() > BODY_CAP - size {
            return Err(BodyError::TooLarge);
        }
        let data_start = pos;
        let data_end = data_start
            .checked_add(size)
            .and_then(|end| end.checked_add(2))
            .ok_or(BodyError::TooLarge)?;
        fill_to(stream, deadline, buffer, &mut encoded, data_end)?;
        if &encoded[data_start + size..data_end] != b"\r\n" {
            return Err(BodyError::Malformed);
        }
        decoded.extend_from_slice(&encoded[data_start..data_start + size]);
        pos = data_end;
        framing = framing.checked_add(2).ok_or(BodyError::TooLarge)?;
        if framing > FRAMING_CAP {
            return Err(BodyError::TooLarge);
        }
    }
}

fn chunk_line(
    stream: &mut TcpStream,
    deadline: Instant,
    buffer: &mut [u8],
    encoded: &mut Vec<u8>,
    pos: usize,
) -> Result<usize, BodyError> {
    loop {
        match scan_line(encoded, pos) {
            LineScan::Found(end) => return Ok(end),
            LineScan::Malformed => return Err(BodyError::Malformed),
            LineScan::NeedMore => {
                if encoded.len() - pos > FRAMING_CAP {
                    return Err(BodyError::TooLarge);
                }
                match read_step(stream, deadline, buffer, encoded) {
                    Ok(true) => return Err(BodyError::Eof),
                    Ok(false) => continue,
                    Err(response) => return Err(BodyError::Transport(response)),
                }
            }
        }
    }
}

fn fill_to(
    stream: &mut TcpStream,
    deadline: Instant,
    buffer: &mut [u8],
    encoded: &mut Vec<u8>,
    needed: usize,
) -> Result<(), BodyError> {
    while encoded.len() < needed {
        match read_step(stream, deadline, buffer, encoded) {
            Ok(true) => return Err(BodyError::Eof),
            Ok(false) => continue,
            Err(response) => return Err(BodyError::Transport(response)),
        }
    }
    Ok(())
}

fn scan_line(bytes: &[u8], pos: usize) -> LineScan {
    let mut index = pos;
    while index < bytes.len() {
        match bytes[index] {
            b'\r' => {
                let Some(&next) = bytes.get(index + 1) else {
                    return LineScan::NeedMore;
                };
                return if next == b'\n' {
                    LineScan::Found(index)
                } else {
                    LineScan::Malformed
                };
            }
            b'\n' => return LineScan::Malformed,
            _ => index += 1,
        }
    }
    LineScan::NeedMore
}

fn chunk_size(line: &[u8]) -> Option<u64> {
    let digits = match line.iter().position(|&byte| byte == b';') {
        Some(end) => &line[..end],
        None => line,
    };
    if digits.is_empty() {
        return None;
    }
    let mut value = 0u64;
    for &byte in digits {
        let digit = (byte as char).to_digit(16)?;
        value = value.checked_mul(16)?.checked_add(u64::from(digit))?;
    }
    Some(value)
}

fn read_step(
    stream: &mut TcpStream,
    deadline: Instant,
    buffer: &mut [u8],
    raw: &mut Vec<u8>,
) -> Result<bool, Response> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Response::Failed {
            detail: "timeout".into(),
        });
    }
    stream
        .set_read_timeout(Some(remaining))
        .map_err(|error| transport_error(&error))?;
    match stream.read(buffer) {
        Ok(0) => Ok(true),
        Ok(read) => {
            raw.extend_from_slice(&buffer[..read]);
            Ok(false)
        }
        Err(error) if error.kind() == ErrorKind::Interrupted => Ok(false),
        Err(error) => Err(transport_error(&error)),
    }
}

fn transport_error(error: &std::io::Error) -> Response {
    match error.kind() {
        ErrorKind::ConnectionRefused => Response::Retryable {
            detail: "connection refused".into(),
        },
        ErrorKind::ConnectionReset => Response::Retryable {
            detail: "connection reset".into(),
        },
        ErrorKind::BrokenPipe => Response::Retryable {
            detail: "broken pipe".into(),
        },
        ErrorKind::UnexpectedEof => Response::Retryable {
            detail: "unexpected eof".into(),
        },
        ErrorKind::WouldBlock | ErrorKind::TimedOut => Response::Failed {
            detail: "timeout".into(),
        },
        kind => Response::Failed {
            detail: format!("{kind:?}"),
        },
    }
}

fn host_header(endpoint: &Endpoint) -> String {
    match endpoint.host {
        IpAddr::V4(host) => format!("{host}:{}", endpoint.port),
        IpAddr::V6(host) => format!("[{host}]:{}", endpoint.port),
    }
}

fn content_length(head: &str) -> Option<usize> {
    head.lines().skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>().ok())?
    })
}

fn transfer_encoding_chunked(head: &str) -> bool {
    head.lines().skip(1).any(|line| {
        let Some((name, value)) = line.split_once(':') else {
            return false;
        };
        name.trim().eq_ignore_ascii_case("transfer-encoding")
            && value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("chunked"))
    })
}

/// Maps a nonempty 200 answer. `ExportMetricsServiceResponse.partial_success`
/// is field 1; `ExportMetricsPartialSuccess.rejected_data_points` is field 1
/// and its `error_message` is field 2. A malformed body stays partial, so a
/// known 200 is never replayed.
fn decode_200(body: &[u8]) -> Response {
    let Some(partial) = len_field(body, 1) else {
        return Response::Partial {
            message: "unparseable partial success".into(),
        };
    };
    let rejected = varint_field(partial, 1).unwrap_or(0);
    let message = len_field(partial, 2)
        .and_then(|field| String::from_utf8(field.to_vec()).ok())
        .filter(|message| !message.is_empty());
    match message {
        Some(message) => Response::Partial { message },
        _ if rejected > 0 => Response::Partial {
            message: format!("the collector rejected {rejected} data points"),
        },
        _ => Response::Success,
    }
}

fn varint_field(mut buffer: &[u8], wanted: u32) -> Option<u64> {
    while !buffer.is_empty() {
        let (key, size) = varint(buffer)?;
        buffer = buffer.get(size..)?;
        match key & 7 {
            0 => {
                let (value, size) = varint(buffer)?;
                buffer = buffer.get(size..)?;
                if u32::try_from(key >> 3).ok() == Some(wanted) {
                    return Some(value);
                }
            }
            1 => buffer = buffer.get(8..)?,
            2 => {
                let (length, size) = varint(buffer)?;
                buffer = buffer.get(size..)?;
                buffer = buffer.get(length as usize..)?;
            }
            5 => buffer = buffer.get(4..)?,
            _ => return None,
        }
    }
    None
}

fn len_field(mut buffer: &[u8], wanted: u32) -> Option<&[u8]> {
    while !buffer.is_empty() {
        let (key, size) = varint(buffer)?;
        buffer = buffer.get(size..)?;
        match key & 7 {
            0 => {
                let (_, size) = varint(buffer)?;
                buffer = buffer.get(size..)?;
            }
            1 => buffer = buffer.get(8..)?,
            2 => {
                let (length, size) = varint(buffer)?;
                buffer = buffer.get(size..)?;
                let length = length as usize;
                let field = buffer.get(..length)?;
                if u32::try_from(key >> 3).ok() == Some(wanted) {
                    return Some(field);
                }
                buffer = buffer.get(length..)?;
            }
            5 => buffer = buffer.get(4..)?,
            _ => return None,
        }
    }
    None
}

fn varint(buffer: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;
    for (index, byte) in buffer.iter().enumerate() {
        if index >= 10 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::os::fd::AsRawFd;
    use std::thread;

    fn hex(text: &str) -> Vec<u8> {
        let clean: String = text
            .chars()
            .filter(|character| !character.is_whitespace())
            .collect();
        (0..clean.len() / 2)
            .map(|index| u8::from_str_radix(&clean[index * 2..index * 2 + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn endpoint_accepts_only_loopback_http() {
        let good = parse_endpoint("http://127.0.0.1:4318/v1/metrics").unwrap();
        assert_eq!(good.host, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(good.port, 4318);
        assert_eq!(good.path, "/v1/metrics");
        let bracket = parse_endpoint("http://[::1]:1/x").unwrap();
        assert_eq!(bracket.host, IpAddr::V6(Ipv6Addr::LOCALHOST));
        assert_eq!(bracket.path, "/x");
        assert_eq!(
            parse_endpoint("http://127.0.0.1:4318").unwrap().path,
            "/v1/metrics"
        );
        for bad in [
            "https://127.0.0.1:1",
            "http://localhost:4318",
            "http://127.0.0.1",
            "http://192.0.2.1:4318/v1/metrics",
            "http://127.0.0.1:4318/v1/metrics?x=1",
            "http://127.0.0.1:4318/v1/metrics#frag",
            "http://127.0.0.1:4318/v 1",
            "http://127.0.0.1:4318/\u{7f}",
        ] {
            assert!(parse_endpoint(bad).is_err(), "{bad} must be rejected");
        }
    }

    #[test]
    fn port_zero_is_rejected() {
        assert!(parse_endpoint("http://127.0.0.1:0/v1/metrics").is_err());
        assert!(parse_endpoint("http://[::1]:0/x").is_err());
    }

    #[test]
    fn encode_matches_golden_bytes() {
        let batch = Batch {
            start_unix_nano: 1000,
            time_unix_nano: 2000,
            metrics: vec![
                Metric {
                    name: "t_count",
                    description: "d",
                    unit: "By",
                    kind: MetricKind::Sum,
                    points: vec![Point {
                        attributes: vec![("link", "ipc".into()), ("direction", "in".into())],
                        value: PointValue::Int(42),
                    }],
                },
                Metric {
                    name: "t_gauge",
                    description: "d",
                    unit: "1",
                    kind: MetricKind::Gauge,
                    points: vec![Point {
                        attributes: Vec::new(),
                        value: PointValue::Int(7),
                    }],
                },
                Metric {
                    name: "t_hist",
                    description: "d",
                    unit: "ms",
                    kind: MetricKind::Histogram,
                    points: vec![Point {
                        attributes: vec![("source", "peer".into())],
                        value: PointValue::Histogram {
                            count: 1,
                            sum: 2.5,
                            bucket_counts: vec![0, 1, 0],
                            bounds: vec![1.0, 5.0],
                        },
                    }],
                },
            ],
        };
        let golden = hex("0a d1 02
             0a 38
             0a 1a 0a 0c 73 65 72 76 69 63 65 2e 6e 61 6d 65 12 0a 0a 08 61 63 70 6f 72 74 65 72
             0a 1a 0a 0f 73 65 72 76 69 63 65 2e 76 65 72 73 69 6f 6e 12 07 0a 05 30 2e 32 2e 30
             12 94 02
             0a 11 0a 08 61 63 70 6f 72 74 65 72 12 05 30 2e 32 2e 30
             12 55
             0a 07 74 5f 63 6f 75 6e 74 12 01 64 1a 02 42 79
             3a 43 0a 3d
             3a 0d 0a 04 6c 69 6e 6b 12 05 0a 03 69 70 63
             3a 11 0a 09 64 69 72 65 63 74 69 6f 6e 12 04 0a 02 69 6e
             11 e8 03 00 00 00 00 00 00
             19 d0 07 00 00 00 00 00 00
             31 2a 00 00 00 00 00 00 00
             10 02 18 01
             12 2e
             0a 07 74 5f 67 61 75 67 65 12 01 64 1a 01 31
             2a 1d 0a 1b
             11 e8 03 00 00 00 00 00 00
             19 d0 07 00 00 00 00 00 00
             31 07 00 00 00 00 00 00 00
             12 78
             0a 06 74 5f 68 69 73 74 12 01 64 1a 02 6d 73
             4a 67 0a 63
             4a 10 0a 06 73 6f 75 72 63 65 12 06 0a 04 70 65 65 72
             11 e8 03 00 00 00 00 00 00
             19 d0 07 00 00 00 00 00 00
             21 01 00 00 00 00 00 00 00
             29 00 00 00 00 00 00 04 40
             31 00 00 00 00 00 00 00 00
             31 01 00 00 00 00 00 00 00
             31 00 00 00 00 00 00 00 00
             39 00 00 00 00 00 00 f0 3f
             39 00 00 00 00 00 00 14 40
             10 02");
        assert_eq!(encode(&batch), golden);
    }

    fn response(status: &str, body: &[u8]) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        out.extend_from_slice(body);
        out
    }

    /// Reads one bounded request so the fixture close carries no unread
    /// bytes and never resets the connection before the client reads.
    fn consume_request(stream: &mut TcpStream) {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut raw = Vec::new();
        let mut buffer = [0u8; 2048];
        let split = loop {
            if let Some(index) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                break index + 4;
            }
            if raw.len() > HEADER_CAP {
                return;
            }
            match stream.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(read) => raw.extend_from_slice(&buffer[..read]),
            }
        };
        let declared = str::from_utf8(&raw[..split])
            .ok()
            .and_then(content_length)
            .unwrap_or(0)
            .min(BODY_CAP);
        let mut body = raw.len() - split;
        while body < declared {
            match stream.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(read) => body += read,
            }
        }
    }

    fn responder(scripts: &[Vec<u8>]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let scripts = scripts.to_vec();
        thread::spawn(move || {
            for script in scripts {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                consume_request(&mut stream);
                let _ = stream.write_all(&script);
            }
        });
        address
    }

    fn endpoint_of(address: SocketAddr) -> Endpoint {
        Endpoint {
            host: address.ip(),
            port: address.port(),
            path: "/v1/metrics".into(),
        }
    }

    fn send(address: SocketAddr, budget: Duration) -> Response {
        post(&endpoint_of(address), &[1], budget, Duration::from_secs(2))
    }

    fn stream_responder(parts: &[&[u8]], hold: Duration) -> (SocketAddr, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let parts: Vec<Vec<u8>> = parts.iter().map(|part| part.to_vec()).collect();
        let handle = thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            consume_request(&mut stream);
            for part in parts {
                if stream.write_all(&part).is_err() {
                    return;
                }
                let _ = stream.flush();
                thread::sleep(Duration::from_millis(20));
            }
            thread::sleep(hold);
        });
        (address, handle)
    }

    fn accept_within(listener: &TcpListener) -> Option<TcpStream> {
        let _ = listener.set_nonblocking(true);
        let mut descriptor = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        if unsafe { libc::poll(&mut descriptor, 1, 2000) } <= 0 {
            return None;
        }
        listener.accept().ok().map(|(stream, _)| stream)
    }

    fn reset_close(stream: TcpStream) {
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        let set = unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                (&linger as *const libc::linger).cast(),
                std::mem::size_of::<libc::linger>() as libc::socklen_t,
            )
        };
        assert_eq!(set, 0, "zero linger must be set");
        drop(stream);
    }

    fn reset_responder(head: &[u8]) -> (SocketAddr, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let head = head.to_vec();
        let handle = thread::spawn(move || {
            let Some(mut stream) = accept_within(&listener) else {
                return;
            };
            consume_request(&mut stream);
            if !head.is_empty() {
                let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                let _ = stream.write_all(&head);
            }
            reset_close(stream);
        });
        (address, handle)
    }

    fn stalled_responder(head: &[u8]) -> (SocketAddr, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let head = head.to_vec();
        let handle = thread::spawn(move || {
            let Some(mut stream) = accept_within(&listener) else {
                return;
            };
            consume_request(&mut stream);
            let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
            let _ = stream.write_all(&head);
            let mut sink = [0u8; 64];
            while matches!(stream.read(&mut sink), Ok(read) if read > 0) {}
        });
        (address, handle)
    }

    #[test]
    fn fake_collector_answers() {
        let ok = responder(&[response("200 OK", b"")]);
        let outcome = send(ok, Duration::from_secs(2));
        assert!(matches!(outcome, Response::Success), "got {outcome:?}");

        let empty_partial = [0x0a, 0x02, 0x08, 0x00];
        let empty = responder(&[response("200 OK", &empty_partial)]);
        assert!(matches!(
            send(empty, Duration::from_secs(2)),
            Response::Success
        ));

        let partial_body = [0x0a, 0x08, 0x12, 0x06, 0x72, 0x65, 0x6a, 0x65, 0x63, 0x74];
        let partial = responder(&[response("200 OK", &partial_body)]);
        let Response::Partial { message } = send(partial, Duration::from_secs(2)) else {
            panic!("partial success expected");
        };
        assert_eq!(message, "reject");

        let rejected = responder(&[response("400 Bad Request", b"")]);
        assert!(matches!(
            send(rejected, Duration::from_secs(2)),
            Response::Rejected { status: 400 }
        ));

        let retryable = responder(&[response("503 Service Unavailable", b"")]);
        assert!(matches!(
            send(retryable, Duration::from_secs(2)),
            Response::Retryable { .. }
        ));

        let stalled = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = stalled.local_addr().unwrap();
        thread::spawn(move || {
            let held = stalled.accept();
            thread::sleep(Duration::from_secs(2));
            drop(held);
        });
        let Response::Failed { detail } = send(address, Duration::from_millis(300)) else {
            panic!("failed response expected");
        };
        assert_eq!(detail, "timeout");

        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = closed.local_addr().unwrap();
        drop(closed);
        assert!(matches!(
            send(address, Duration::from_secs(2)),
            Response::Retryable { .. }
        ));
    }

    #[test]
    fn zero_gauge_keeps_value_field() {
        let batch = Batch {
            start_unix_nano: 1000,
            time_unix_nano: 2000,
            metrics: Vec::new(),
        };
        let point = Point {
            attributes: Vec::new(),
            value: PointValue::Int(0),
        };
        assert_eq!(
            number_point(&batch, &point),
            hex("11 e8 03 00 00 00 00 00 00
                 19 d0 07 00 00 00 00 00 00
                 31 00 00 00 00 00 00 00 00")
        );
    }

    #[test]
    fn populated_zero_sum_histogram_keeps_sum() {
        let batch = Batch {
            start_unix_nano: 1000,
            time_unix_nano: 2000,
            metrics: Vec::new(),
        };
        let point = Point {
            attributes: Vec::new(),
            value: PointValue::Histogram {
                count: 2,
                sum: 0.0,
                bucket_counts: vec![2],
                bounds: vec![1.0],
            },
        };
        assert_eq!(
            histogram_point(&batch, &point),
            hex("11 e8 03 00 00 00 00 00 00
                 19 d0 07 00 00 00 00 00 00
                 21 02 00 00 00 00 00 00 00
                 29 00 00 00 00 00 00 00 00
                 31 02 00 00 00 00 00 00 00
                 39 00 00 00 00 00 00 f0 3f")
        );
    }

    #[test]
    fn chunked_replies_finish_without_waiting_for_eof() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\
            Transfer-Encoding: CHUNKED\r\n\r\n0\r\n\r\n";
        let (address, handle) = stream_responder(&[raw], Duration::from_millis(400));
        let outcome = send(address, Duration::from_millis(200));
        handle.join().unwrap();
        assert!(matches!(outcome, Response::Success), "got {outcome:?}");

        let trailer = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
            0;ext=yes\r\nX-Trailer: y\r\n\r\n";
        let (address, handle) = stream_responder(&[trailer], Duration::ZERO);
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        assert!(matches!(outcome, Response::Success), "got {outcome:?}");
    }

    #[test]
    fn chunked_split_partial_body_is_reassembled() {
        let first = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
            5;ext=1\r\n\x0a\x08\x12\x06\x72";
        let second = b"\r\n5\r\n\x65\x6a\x65\x63\x74\r\n0\r\n\r\n";
        let (address, handle) =
            stream_responder(&[first.as_slice(), second.as_slice()], Duration::ZERO);
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        let Response::Partial { message } = outcome else {
            panic!("partial success expected, got {outcome:?}");
        };
        assert_eq!(message, "reject");
    }

    #[test]
    fn declared_bodies_truncate_excess_and_reject_short() {
        let excess = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nEXTRA";
        let (address, handle) = stream_responder(&[excess], Duration::ZERO);
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        assert!(matches!(outcome, Response::Success), "got {outcome:?}");

        let short = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab";
        let (address, handle) = stream_responder(&[short], Duration::ZERO);
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        assert!(
            matches!(outcome, Response::Failed { .. }),
            "got {outcome:?}"
        );
        assert!(
            !matches!(outcome, Response::Retryable { .. }),
            "a known 200 must not replay"
        );
    }

    #[test]
    fn malformed_or_capped_chunks_are_failed() {
        let malformed: [&[u8]; 2] = [
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\nab\r\n",
        ];
        // Both fixtures keep a known 200: a malformed body must not retry.
        for raw in malformed {
            let (address, handle) = stream_responder(&[raw], Duration::ZERO);
            let outcome = send(address, Duration::from_secs(2));
            handle.join().unwrap();
            assert!(
                matches!(outcome, Response::Failed { .. }),
                "got {outcome:?}"
            );
        }

        let capped = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n10001\r\n";
        let (address, handle) = stream_responder(&[capped], Duration::ZERO);
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        let Response::Failed { detail } = outcome else {
            panic!("failed response expected, got {outcome:?}");
        };
        assert_eq!(detail, "body too large");
    }

    #[test]
    fn pre_header_reset_stays_retryable() {
        let (address, handle) = reset_responder(b"");
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        let Response::Retryable { detail } = outcome else {
            panic!("pre-header reset must stay retryable, got {outcome:?}");
        };
        assert_eq!(detail, "connection reset");
    }

    #[test]
    fn post_header_reset_fails_known_200_for_every_body_mode() {
        for head in [
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".as_slice(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab".as_slice(),
            b"HTTP/1.1 200 OK\r\n\r\n".as_slice(),
        ] {
            let (address, handle) = reset_responder(head);
            let outcome = send(address, Duration::from_secs(2));
            handle.join().unwrap();
            let Response::Failed { detail } = outcome else {
                panic!("known 200 must fail after reset in {head:?}, got {outcome:?}");
            };
            assert_eq!(detail, "connection reset");
        }
    }

    #[test]
    fn post_header_reset_keeps_status_classification() {
        let (address, handle) = reset_responder(
            b"HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\n\r\n",
        );
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        let Response::Retryable { detail } = outcome else {
            panic!("a known 429 must stay retryable, got {outcome:?}");
        };
        assert_eq!(detail, "status 429");

        let (address, handle) =
            reset_responder(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\n");
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        let Response::Retryable { detail } = outcome else {
            panic!("a known 503 must stay retryable, got {outcome:?}");
        };
        assert_eq!(detail, "status 503");

        let (address, handle) = reset_responder(b"HTTP/1.1 400 Bad Request\r\n\r\n");
        let outcome = send(address, Duration::from_secs(2));
        handle.join().unwrap();
        assert!(
            matches!(outcome, Response::Rejected { status: 400 }),
            "a known 400 must reject, got {outcome:?}"
        );
    }

    #[test]
    fn post_header_timeout_classifies_by_status() {
        let (address, handle) = stalled_responder(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n");
        let outcome = send(address, Duration::from_millis(300));
        handle.join().unwrap();
        let Response::Failed { detail } = outcome else {
            panic!("a known 200 must not retry after timeout, got {outcome:?}");
        };
        assert_eq!(detail, "timeout");

        let (address, handle) = stalled_responder(
            b"HTTP/1.1 503 Service Unavailable\r\nTransfer-Encoding: chunked\r\n\r\n",
        );
        let outcome = send(address, Duration::from_millis(300));
        handle.join().unwrap();
        let Response::Retryable { detail } = outcome else {
            panic!("a known 503 must stay retryable after timeout, got {outcome:?}");
        };
        assert_eq!(detail, "status 503");
    }

    #[test]
    fn partial_export_without_text_is_reported() {
        let rejected = [0x0a, 0x02, 0x08, 0x03];
        let Response::Partial { message } = decode_200(&rejected) else {
            panic!("a rejected-point count without text is partial");
        };
        assert_eq!(message, "the collector rejected 3 data points");

        let with_text = [0x0a, 0x06, 0x08, 0x02, 0x12, 0x02, b'b', b'x'];
        let Response::Partial { message } = decode_200(&with_text) else {
            panic!("partial success with text keeps the text");
        };
        assert_eq!(message, "bx");

        let malformed = [0xff_u8, 0xff];
        let Response::Partial { message } = decode_200(&malformed) else {
            panic!("a malformed 200 body is partial");
        };
        assert_eq!(message, "unparseable partial success");

        let empty = [0x0a, 0x02, 0x08, 0x00];
        assert!(matches!(decode_200(&empty), Response::Success));

        for body in [
            rejected.as_slice(),
            with_text.as_slice(),
            malformed.as_slice(),
            empty.as_slice(),
        ] {
            assert!(
                !matches!(decode_200(body), Response::Retryable { .. }),
                "a known 200 is never replayed"
            );
        }
    }
}

#[cfg(test)]
mod properties {
    use super::*;
    use ephyra::{Config, Source, check};

    /// 1 to 6 distinct field numbers, each with a small or a full-range
    /// value.
    fn fields(g: &mut Source) -> Vec<(u32, u64)> {
        let mut numbers: Vec<u32> = (1..=300).collect();
        let count: usize = g.int(1..=6);
        (0..count)
            .map(|_| {
                let field = numbers.swap_remove(g.index(numbers.len()));
                let value = if g.bool_with(0.5) {
                    g.int(0u64..=1000)
                } else {
                    g.int(0u64..=u64::MAX)
                };
                (field, value)
            })
            .collect()
    }

    /// A varint decodes to its value in at most ten minimal bytes, and a
    /// field keeps its address among other fields.
    #[test]
    fn varints_round_trip_and_keep_their_field_addressable() {
        let report = check(&Config::default().tests(300), fields, |fields| {
            for (_field, value) in &fields {
                let mut out = Vec::new();
                push_varint(&mut out, *value);
                assert!(out.len() <= 10);
                assert_eq!(varint(&out), Some((*value, out.len())));
                assert!(
                    out.len() == 1 || out.last().is_some_and(|byte| byte & 0x7f != 0),
                    "the encoding is not minimal"
                );
            }
            let mut message = Vec::new();
            for (field, value) in &fields {
                push_varint_field(&mut message, *field, *value);
            }
            for (field, value) in &fields {
                assert_eq!(varint_field(&message, *field), Some(*value));
            }
            assert_eq!(varint_field(&message, 301), None);
        });
        report.assert_passed();
    }
}
