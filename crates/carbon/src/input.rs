//! Carbon plaintext TCP/UDP and pickle TCP receivers.

use std::io::{BufRead, BufReader, ErrorKind};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};

use crate::config::{Config, ReceiverProtocol, ReceiverSpec, normalize_listen};
use crate::metrics::{Metrics, Protocol};
use crate::parse;
use crate::pickle::{self, FrameReadError};
use crate::pipeline::{IngestBatch, Pipeline, Point};

const READ_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone)]
enum Sink {
    Direct(Arc<Pipeline>),
    Buffered(Sender<IngestBatch>),
}

impl Sink {
    fn send(&self, batch: IngestBatch) {
        match self {
            Self::Direct(pipeline) => pipeline.add_batch(batch),
            Self::Buffered(sender) => {
                let _ = sender.send(batch);
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct ReceiverInfo {
    pub name: String,
    pub protocol: Protocol,
    pub addr: SocketAddr,
}

struct ReceiverHandle {
    info: ReceiverInfo,
    accept_thread: Option<JoinHandle<()>>,
    buffer_thread: Option<JoinHandle<()>>,
}

pub struct ReceiverSet {
    handles: Vec<ReceiverHandle>,
    stop_accept: Arc<AtomicBool>,
    stop_drain: Arc<AtomicBool>,
}

impl ReceiverSet {
    pub fn receivers(&self) -> Vec<ReceiverInfo> {
        self.handles
            .iter()
            .map(|handle| handle.info.clone())
            .collect()
    }

    pub fn stop(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop_accept.store(true, Ordering::SeqCst);
        for handle in &mut self.handles {
            if let Some(thread) = handle.accept_thread.take() {
                let _ = thread.join();
            }
        }
        // Give existing connections a short opportunity to enqueue their final lines.
        thread::sleep(Duration::from_millis(100));
        self.stop_drain.store(true, Ordering::SeqCst);
        for handle in &mut self.handles {
            if let Some(thread) = handle.buffer_thread.take() {
                let _ = thread.join();
            }
        }
    }
}

impl Drop for ReceiverSet {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

pub fn start_all(
    config: &Config,
    pipeline: Arc<Pipeline>,
    metrics: Arc<Metrics>,
) -> Result<ReceiverSet, String> {
    let specs = config.receiver_specs().map_err(|error| error.to_string())?;
    let stop_accept = Arc::new(AtomicBool::new(false));
    let stop_drain = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    for spec in specs {
        let (sink, buffer_thread) = if spec.buffer_size > 0 {
            let (sender, receiver) = bounded(spec.buffer_size);
            let worker = spawn_buffer_worker(receiver, pipeline.clone(), stop_drain.clone());
            (Sink::Buffered(sender), Some(worker))
        } else {
            (Sink::Direct(pipeline.clone()), None)
        };

        let started = match spec.protocol {
            ReceiverProtocol::Tcp => {
                start_tcp(&spec, sink.clone(), metrics.clone(), stop_accept.clone())
            }
            ReceiverProtocol::Udp => {
                start_udp(&spec, sink.clone(), metrics.clone(), stop_accept.clone())
            }
            ReceiverProtocol::Pickle => {
                start_pickle(&spec, sink.clone(), metrics.clone(), stop_accept.clone())
            }
        };

        match started {
            Ok((info, accept_thread)) => handles.push(ReceiverHandle {
                info,
                accept_thread: Some(accept_thread),
                buffer_thread,
            }),
            Err(error) => {
                stop_accept.store(true, Ordering::SeqCst);
                for handle in &mut handles {
                    if let Some(thread) = handle.accept_thread.take() {
                        let _ = thread.join();
                    }
                }
                stop_drain.store(true, Ordering::SeqCst);
                for handle in &mut handles {
                    if let Some(thread) = handle.buffer_thread.take() {
                        let _ = thread.join();
                    }
                }
                if let Some(thread) = buffer_thread {
                    stop_drain.store(true, Ordering::SeqCst);
                    let _ = thread.join();
                }
                return Err(error);
            }
        }
    }

    Ok(ReceiverSet {
        handles,
        stop_accept,
        stop_drain,
    })
}

fn spawn_buffer_worker(
    receiver: Receiver<IngestBatch>,
    pipeline: Arc<Pipeline>,
    stop_drain: Arc<AtomicBool>,
) -> JoinHandle<()> {
    thread::spawn(move || {
        loop {
            match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(batch) => pipeline.add_batch(batch),
                Err(RecvTimeoutError::Timeout) => {
                    if stop_drain.load(Ordering::Relaxed) && receiver.is_empty() {
                        break;
                    }
                }
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    })
}

fn protocol_for(spec: &ReceiverSpec) -> Protocol {
    match spec.protocol {
        ReceiverProtocol::Tcp => Protocol::Tcp,
        ReceiverProtocol::Udp => Protocol::Udp,
        ReceiverProtocol::Pickle => Protocol::Pickle,
    }
}

fn start_tcp(
    spec: &ReceiverSpec,
    sink: Sink,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<(ReceiverInfo, JoinHandle<()>), String> {
    let listener = TcpListener::bind(normalize_listen(&spec.listen)).map_err(|error| {
        format!(
            "cannot bind {} receiver {:?} on {:?}: {error}",
            spec.protocol.as_str(),
            spec.name,
            spec.listen
        )
    })?;
    let addr = listener
        .local_addr()
        .map_err(|error| format!("receiver {} address: {error}", spec.name))?;
    listener
        .set_nonblocking(true)
        .map_err(|error| format!("receiver {} nonblocking: {error}", spec.name))?;
    let protocol = protocol_for(spec);
    let name = spec.name.clone();
    let accept_name = name.clone();
    let accept_thread = thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, peer)) => {
                    let sink = sink.clone();
                    let metrics = metrics.clone();
                    let name = name.clone();
                    thread::spawn(move || {
                        handle_tcp_connection(stream, peer, protocol, &name, sink, metrics);
                    });
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(error) => {
                    eprintln!("go-carbon-rs: receiver {accept_name}: accept failed: {error}");
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
    });
    Ok((
        ReceiverInfo {
            name: spec.name.clone(),
            protocol,
            addr,
        },
        accept_thread,
    ))
}

fn handle_tcp_connection(
    stream: TcpStream,
    peer: SocketAddr,
    protocol: Protocol,
    name: &str,
    sink: Sink,
    metrics: Arc<Metrics>,
) {
    if let Err(error) = stream.set_read_timeout(Some(READ_TIMEOUT)) {
        eprintln!("go-carbon-rs: receiver {name}: set read timeout: {error}");
        return;
    }
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line) {
            Ok(0) => break,
            Ok(_) => {
                if !line.ends_with(b"\n") {
                    eprintln!("go-carbon-rs: receiver {name}: unfinished line from {peer}");
                    break;
                }
                metrics.record_received(protocol, 1);
                match parse::parse_plain_line(&line) {
                    Ok(plain) => {
                        sink.send(IngestBatch {
                            protocol,
                            name: plain.name,
                            points: vec![Point {
                                timestamp: plain.timestamp,
                                value: plain.value,
                            }],
                        });
                    }
                    Err(_) => metrics.record_rejected(protocol, 1),
                }
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(_) => {
                metrics.record_rejected(protocol, 1);
                break;
            }
        }
    }
}

fn start_udp(
    spec: &ReceiverSpec,
    sink: Sink,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<(ReceiverInfo, JoinHandle<()>), String> {
    let socket = UdpSocket::bind(normalize_listen(&spec.listen)).map_err(|error| {
        format!(
            "cannot bind {} receiver {:?} on {:?}: {error}",
            spec.protocol.as_str(),
            spec.name,
            spec.listen
        )
    })?;
    let addr = socket
        .local_addr()
        .map_err(|error| format!("receiver {} address: {error}", spec.name))?;
    socket
        .set_read_timeout(Some(Duration::from_millis(100)))
        .map_err(|error| format!("receiver {} read timeout: {error}", spec.name))?;
    let protocol = protocol_for(spec);
    let name = spec.name.clone();
    let thread_name = name.clone();
    let accept_thread = thread::spawn(move || {
        let mut buffer = [0u8; 65_535];
        while !stop.load(Ordering::Relaxed) {
            match socket.recv_from(&mut buffer) {
                Ok((length, peer)) => {
                    for line in buffer[..length].split_inclusive(|byte| *byte == b'\n') {
                        metrics.record_received(protocol, 1);
                        match parse::parse_plain_line(line) {
                            Ok(plain) => {
                                sink.send(IngestBatch {
                                    protocol,
                                    name: plain.name,
                                    points: vec![Point {
                                        timestamp: plain.timestamp,
                                        value: plain.value,
                                    }],
                                });
                            }
                            Err(_) => metrics.record_rejected(protocol, 1),
                        }
                    }
                    if length == 0 {
                        eprintln!(
                            "go-carbon-rs: receiver {thread_name}: empty datagram from {peer}"
                        );
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(error) => {
                    metrics.record_rejected(protocol, 1);
                    eprintln!("go-carbon-rs: receiver {thread_name}: UDP read failed: {error}");
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
    });
    Ok((
        ReceiverInfo {
            name: spec.name.clone(),
            protocol,
            addr,
        },
        accept_thread,
    ))
}

fn start_pickle(
    spec: &ReceiverSpec,
    sink: Sink,
    metrics: Arc<Metrics>,
    stop: Arc<AtomicBool>,
) -> Result<(ReceiverInfo, JoinHandle<()>), String> {
    let listener = TcpListener::bind(normalize_listen(&spec.listen)).map_err(|error| {
        format!(
            "cannot bind pickle receiver {:?} on {:?}: {error}",
            spec.name, spec.listen
        )
    })?;
    let addr = listener
        .local_addr()
        .map_err(|error| format!("receiver {} address: {error}", spec.name))?;
    listener
        .set_nonblocking(true)
        .map_err(|error| format!("receiver {} nonblocking: {error}", spec.name))?;
    let max_message_size = spec.max_message_size;
    let name = spec.name.clone();
    let accept_name = name.clone();
    let accept_thread = thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, peer)) => {
                    let sink = sink.clone();
                    let metrics = metrics.clone();
                    let name = name.clone();
                    thread::spawn(move || {
                        handle_pickle_connection(
                            stream,
                            peer,
                            max_message_size,
                            &name,
                            sink,
                            metrics,
                        );
                    });
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(error) => {
                    eprintln!("go-carbon-rs: receiver {accept_name}: accept failed: {error}");
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
    });
    Ok((
        ReceiverInfo {
            name: spec.name.clone(),
            protocol: Protocol::Pickle,
            addr,
        },
        accept_thread,
    ))
}

fn handle_pickle_connection(
    mut stream: TcpStream,
    peer: SocketAddr,
    max_message_size: u32,
    name: &str,
    sink: Sink,
    metrics: Arc<Metrics>,
) {
    if let Err(error) = stream.set_read_timeout(Some(READ_TIMEOUT)) {
        eprintln!("go-carbon-rs: receiver {name}: set read timeout: {error}");
        return;
    }
    loop {
        match pickle::read_frame(&mut stream, max_message_size) {
            Ok(None) => break,
            Ok(Some(payload)) => match pickle::parse_message(&payload) {
                Ok(series) => {
                    for series in series {
                        if series.points.is_empty() {
                            continue;
                        }
                        sink.send(IngestBatch {
                            protocol: Protocol::Pickle,
                            name: series.name,
                            points: series
                                .points
                                .into_iter()
                                .map(|(timestamp, value)| Point { timestamp, value })
                                .collect(),
                        });
                    }
                }
                Err(error) => {
                    metrics.record_rejected(Protocol::Pickle, 1);
                    eprintln!("go-carbon-rs: receiver {name}: bad pickle from {peer}: {error}");
                    break;
                }
            },
            Err(error) => {
                metrics.record_rejected(Protocol::Pickle, 1);
                if !matches!(error, FrameReadError::Io(ref io) if io.kind() == ErrorKind::UnexpectedEof)
                {
                    eprintln!("go-carbon-rs: receiver {name}: pickle frame from {peer}: {error}");
                }
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::{SchemaSet, Schemas};
    use std::io::Write;
    use std::time::Instant;

    fn test_config() -> Config {
        let mut config = Config::default();
        config.udp.listen = "127.0.0.1:0".into();
        config.tcp.listen = "127.0.0.1:0".into();
        config.pickle.listen = "127.0.0.1:0".into();
        config
    }

    fn test_pipeline(config: &Config, metrics: Arc<Metrics>) -> Arc<Pipeline> {
        let schemas = SchemaSet {
            schemas: Schemas::parse("[default]\npattern = .*\nretentions = 60:60\n").unwrap(),
            aggregations: crate::aggregation::Aggregations::default(),
        };
        Pipeline::new(config, schemas, metrics).unwrap()
    }

    fn wait_for(mut predicate: impl FnMut() -> bool) {
        let started = Instant::now();
        while !predicate() {
            assert!(started.elapsed() < Duration::from_secs(5), "timed out");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn send_tcp(addr: SocketAddr, bytes: &[u8]) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(bytes).unwrap();
        drop(stream);
    }

    fn render_metrics(metrics: &Metrics) -> String {
        metrics.render(&std::collections::BTreeMap::new())
    }

    #[test]
    fn tcp_plaintext_listener_semantics() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let tcp = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Tcp)
            .unwrap();
        send_tcp(
            tcp.addr,
            b"a.b 1 100\n\nbad line\na.c 2 100\ntrailing-without-newline",
        );
        wait_for(|| metrics.cache_points() >= 2);
        receivers.stop();
        let rendered = metrics.render(&std::collections::BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_received_total{protocol=\"tcp\"} 4"));
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 2"));
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"parse\"} 2"));
    }

    #[test]
    fn udp_plaintext_listener_semantics() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let udp = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Udp)
            .unwrap();
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .send_to(b"a.b 1 100\nc.d 2 100\ntrailing 3 100", udp.addr)
            .unwrap();
        socket.send_to(b"bad", udp.addr).unwrap();
        wait_for(|| metrics.cache_points() >= 3);
        receivers.stop();
        let rendered = metrics.render(&std::collections::BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_received_total{protocol=\"udp\"} 4"));
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 3"));
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"parse\"} 1"));
    }

    #[test]
    fn pickle_listener_frame_semantics() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let pickle = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Pickle)
            .unwrap();
        let payload = include_bytes!("../testdata/pickle_multi.bin");
        let mut framed = Vec::new();
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(payload);
        let mut stream = TcpStream::connect(pickle.addr).unwrap();
        stream.write_all(&framed).unwrap();
        drop(stream);
        wait_for(|| metrics.cache_points() >= 4);
        // A separate frame with an oversized prefix is rejected and closes the connection.
        let mut bad = TcpStream::connect(pickle.addr).unwrap();
        bad.write_all(&u32::MAX.to_be_bytes()).unwrap();
        drop(bad);
        wait_for(|| {
            metrics
                .render(&std::collections::BTreeMap::new())
                .contains("brownfield_ingest_points_rejected_total{reason=\"parse\"} 1")
        });
        receivers.stop();
        let rendered = metrics.render(&std::collections::BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 4"));
    }

    #[test]
    fn plaintext_invalid_utf8_metric_name_is_dropped_and_counted() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let tcp = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Tcp)
            .unwrap();
        // DEF-007 repro from QA Report 1: raw non-UTF-8 byte in a plaintext name.
        send_tcp(tcp.addr, b"qa.p.bad\xff 8 100\n");
        wait_for(|| {
            render_metrics(&metrics)
                .contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 1")
        });
        receivers.stop();
        let rendered = render_metrics(&metrics);
        assert!(
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 1")
        );
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid\"} 0"));
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"parse\"} 0"));
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 0"));
        assert_eq!(pipeline.cache_len(), 0);
        assert_eq!(metrics.cache_points(), 0);
    }

    #[test]
    fn pickle_invalid_utf8_metric_name_is_dropped_and_counted() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let pickle = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Pickle)
            .unwrap();
        // Protocol-2 pickle for [(b"pk.bad\xffx", (100, 1.5))]. The decoder
        // preserves the raw name bytes; the pipeline rejects them as UTF-8.
        let payload = b"\x80\x02]q\x00X\x08\x00\x00\x00pk.bad\xffxq\x01KdG?\xf8\x00\x00\x00\x00\x00\x00\x86q\x02\x86q\x03a.";
        let mut framed = Vec::new();
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(payload);
        send_tcp(pickle.addr, &framed);
        wait_for(|| {
            render_metrics(&metrics)
                .contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 1")
        });
        receivers.stop();
        let rendered = render_metrics(&metrics);
        assert!(
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 1")
        );
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid\"} 0"));
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"parse\"} 0"));
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 0"));
        assert_eq!(pipeline.cache_len(), 0);
        assert_eq!(metrics.cache_points(), 0);
    }

    #[test]
    fn invalid_name_drops_do_not_increment_accepted_but_queued_control_does() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let tcp = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Tcp)
            .unwrap();
        // QA DEF-011 probe: five pre-queue invalid-name drops plus one valid
        // control point that is validated and inserted into the cache.
        send_tcp(
            tcp.addr,
            b"qa.p.bad\xff 1 100\nqa.p.bad\xff 2 101\nqa.p.bad\xff 3 102\n\
              qa.p.bad\xff 4 103\nqa.p.bad\xff 5 104\nvalid.control 7 100\n",
        );
        wait_for(|| {
            let rendered = render_metrics(&metrics);
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 5")
                && rendered.contains("brownfield_ingest_points_accepted_total 1")
                && pipeline.cache_len() == 1
        });
        receivers.stop();
        let rendered = render_metrics(&metrics);
        assert!(
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 5")
        );
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 1"));
        assert_eq!(pipeline.cache_len(), 1);
    }

    #[test]
    fn buffered_receiver_drains_into_cache() {
        let mut config = test_config();
        config.tcp.buffer_size = 8;
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(&config, metrics.clone());
        let receivers = start_all(&config, pipeline.clone(), metrics.clone()).unwrap();
        let tcp = receivers
            .receivers()
            .into_iter()
            .find(|info| info.protocol == Protocol::Tcp)
            .unwrap();
        send_tcp(tcp.addr, b"a.b 1 100\n");
        wait_for(|| metrics.cache_points() >= 1);
        receivers.stop();
    }
}
