//! OpenWire frame size limits (`openwireInitialMaxFrameSize`,
//! `openwireMaxFrameSize`, `openwireMaxInflatedMessageDataSize`) and minimum
//! frame size enforcement.

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use saranga_protocol_openwire::commands::*;
use saranga_protocol_openwire::primitive::{self, Primitive, PrimitiveMap};
use saranga_protocol_openwire::{OpenWireProtocol, WireFormat};
use saranga_server::postoffice::SelectorFilters;
use saranga_server::{Acceptor, Broker, BrokerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Client {
    s: TcpStream,
    wf: WireFormat,
}

impl Client {
    async fn send(&mut self, cmd: DataStructure) {
        let frame = self.wf.marshal(Some(&cmd)).unwrap();
        self.s.write_all(&frame).await.unwrap();
    }

    async fn recv(&mut self) -> Option<DataStructure> {
        let n = match self.s.read_u32().await {
            Ok(n) => n,
            Err(_) => return None,
        };
        let mut b = n.to_be_bytes().to_vec();
        b.resize(4 + n as usize, 0);
        self.s.read_exact(&mut b[4..]).await.ok()?;
        self.wf.unmarshal(&b).ok().flatten()
    }

    async fn answer(&mut self, id: i32) -> Option<bool> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match self.recv().await? {
                    DataStructure::Response(r) if r.correlation_id == id => return Some(true),
                    DataStructure::IntegerResponse(r) if r.correlation_id == id => {
                        return Some(true);
                    }
                    DataStructure::ExceptionResponse(e) if e.correlation_id == id => {
                        return Some(false);
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("timely answer or close")
    }

    async fn expect_closed(&mut self) {
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            while self.recv().await.is_some() {}
        })
        .await;
        assert!(closed.is_ok(), "connection stayed open");
    }

    async fn send_wire_format(&mut self) {
        let mut props = PrimitiveMap::new();
        props.insert("MaxFrameSize".into(), Primitive::Long(i64::MAX));
        let mut bytes = Vec::new();
        primitive::write_map(&mut bytes, Some(&props)).unwrap();
        self.send(DataStructure::WireFormatInfo(WireFormatInfo {
            magic: b"ActiveMQ".to_vec(),
            version: 12,
            marshalled_properties: Some(bytes),
        }))
        .await;
    }

    async fn connect(&mut self, client_id: &str) {
        self.send_wire_format().await;
        self.send(DataStructure::ConnectionInfo(ConnectionInfo {
            command_id: 1,
            response_required: true,
            connection_id: Some(ConnectionId {
                value: Some(client_id.into()),
            }),
            client_id: Some(client_id.into()),
            ..Default::default()
        }))
        .await;
        assert_eq!(self.answer(1).await, Some(true));
    }
}

async fn start_broker(
    params: &[(&str, &str)],
) -> (
    std::net::SocketAddr,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let mut cfg = BrokerConfig::new(Arc::new(SelectorFilters));
    cfg.protocols.push(Arc::new(OpenWireProtocol::new()));
    let broker = Broker::start(cfg).await.unwrap();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let mut acceptor = Acceptor::default();
    for &(k, v) in params {
        acceptor.params.insert(k.to_owned(), v.to_owned());
    }
    let task = tokio::spawn(broker.serve_acceptor(l, acceptor));
    (addr, task)
}

#[tokio::test]
async fn initial_and_post_login_max_frame_size_enforced() {
    let (addr, task) = start_broker(&[
        ("openwireInitialMaxFrameSize", "512"),
        ("openwireMaxFrameSize", "2048"),
    ])
    .await;

    // Pre-login ConnectionInfo exceeding openwireInitialMaxFrameSize closes immediately.
    let mut c = Client {
        s: TcpStream::connect(addr).await.unwrap(),
        wf: WireFormat::new(12),
    };
    c.send_wire_format().await;
    // Drain the server's handshake WireFormatInfo before sending oversized frame.
    let _ = c.recv().await;
    c.send(DataStructure::ConnectionInfo(ConnectionInfo {
        command_id: 1,
        response_required: true,
        connection_id: Some(ConnectionId {
            value: Some("c1".into()),
        }),
        client_id: Some("x".repeat(600)),
        ..Default::default()
    }))
    .await;
    c.expect_closed().await;

    // After login, frames between initial (512) and max (2048) succeed,
    // while frames > 2048 close the connection immediately.
    let mut c = Client {
        s: TcpStream::connect(addr).await.unwrap(),
        wf: WireFormat::new(12),
    };
    c.connect("c2").await;
    let sid = SessionId {
        connection_id: Some("c2".into()),
        value: 1,
    };
    c.send(DataStructure::SessionInfo(SessionInfo {
        command_id: 2,
        response_required: true,
        session_id: Some(sid.clone()),
    }))
    .await;
    assert_eq!(c.answer(2).await, Some(true));

    // ProducerInfo with destination name ~1000 bytes (> 512 initial, < 2048 max) succeeds.
    let pid1 = ProducerId {
        connection_id: Some("c2".into()),
        session_id: 1,
        value: 1,
    };
    c.send(DataStructure::ProducerInfo(ProducerInfo {
        command_id: 3,
        response_required: true,
        producer_id: Some(pid1),
        destination: Some(Destination::topic("a".repeat(1000))),
        ..Default::default()
    }))
    .await;
    assert_eq!(c.answer(3).await, Some(true));

    // ProducerInfo > 2048 bytes closes the connection immediately.
    let pid2 = ProducerId {
        connection_id: Some("c2".into()),
        session_id: 1,
        value: 2,
    };
    c.send(DataStructure::ProducerInfo(ProducerInfo {
        command_id: 4,
        response_required: true,
        producer_id: Some(pid2),
        destination: Some(Destination::topic("b".repeat(2500))),
        ..Default::default()
    }))
    .await;
    c.expect_closed().await;

    task.abort();
}

#[tokio::test]
async fn zero_frame_size_is_rejected_and_closes_connection() {
    let (addr, task) = start_broker(&[]).await;
    let mut c = Client {
        s: TcpStream::connect(addr).await.unwrap(),
        wf: WireFormat::new(12),
    };
    c.connect("c-zero").await;
    // Send a 0-length frame prefix.
    c.s.write_all(&0i32.to_be_bytes()).await.unwrap();
    c.expect_closed().await;
    task.abort();
}

#[tokio::test]
async fn inflated_message_size_limit_rejects_oversized_compressed_message() {
    let (addr, task) = start_broker(&[("openwireMaxInflatedMessageDataSize", "256")]).await;
    let mut c = Client {
        s: TcpStream::connect(addr).await.unwrap(),
        wf: WireFormat::new(12),
    };
    c.connect("c-inflate").await;
    let sid = SessionId {
        connection_id: Some("c-inflate".into()),
        value: 1,
    };
    c.send(DataStructure::SessionInfo(SessionInfo {
        command_id: 2,
        response_required: true,
        session_id: Some(sid),
    }))
    .await;
    assert_eq!(c.answer(2).await, Some(true));
    let pid = ProducerId {
        connection_id: Some("c-inflate".into()),
        session_id: 1,
        value: 1,
    };
    let dest = Destination::queue("q-inflate");
    c.send(DataStructure::ProducerInfo(ProducerInfo {
        command_id: 3,
        response_required: true,
        producer_id: Some(pid.clone()),
        destination: Some(dest.clone()),
        ..Default::default()
    }))
    .await;
    assert_eq!(c.answer(3).await, Some(true));

    // Compress 512 zeros (> 256 limit) into a tiny BytesMessage payload.
    let raw = vec![0u8; 512];
    let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(&raw).unwrap();
    let deflated = enc.finish().unwrap();
    let mut body = (raw.len() as i32).to_be_bytes().to_vec();
    body.extend_from_slice(&deflated);

    c.send(DataStructure::Message(Message {
        data_type: 24, // BytesMessage
        command_id: 4,
        response_required: true,
        compressed: true,
        producer_id: Some(pid.clone()),
        destination: Some(dest.clone()),
        message_id: Some(MessageId {
            producer_id: Some(pid.clone()),
            producer_sequence_id: 1,
            ..Default::default()
        }),
        content: Some(body),
        ..Default::default()
    }))
    .await;
    assert_eq!(c.answer(4).await, Some(false));

    // Compress 128 zeros (<= 256 limit) -> accepted.
    let small = vec![0u8; 128];
    let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(&small).unwrap();
    let deflated = enc.finish().unwrap();
    let mut body = (small.len() as i32).to_be_bytes().to_vec();
    body.extend_from_slice(&deflated);

    c.send(DataStructure::Message(Message {
        data_type: 24,
        command_id: 5,
        response_required: true,
        compressed: true,
        producer_id: Some(pid.clone()),
        destination: Some(dest),
        message_id: Some(MessageId {
            producer_id: Some(pid),
            producer_sequence_id: 2,
            ..Default::default()
        }),
        content: Some(body),
        ..Default::default()
    }))
    .await;
    assert_eq!(c.answer(5).await, Some(true));

    task.abort();
}
