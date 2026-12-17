//! `saranga data imp` (`XmlDataImporter`, `XMLMessageImporter`): the
//! addresses, queues and messages of a `data exp` file sent to a running
//! broker over Core. Each message goes to the queues it was on, by their
//! IDs (`_AMQ_ROUTE_TO`), which management gives.

use std::collections::HashMap;
use std::io::BufReader;
use std::path::PathBuf;

use anyhow::{Context, bail};
use clap::Args;
use saranga_client::{
    CoreMessage, MessageExt, PropertyValue, QueueConfiguration, RoutingType, Session,
    SessionOptions, SimpleString, message_type,
};
use saranga_server::management::json::Json;
use saranga_storage::java;

use super::xml::{Event, Reader, is_white_space};
use crate::client::management::Requestor;

#[derive(Args)]
pub struct ImportArgs {
    #[command(flatten)]
    common: crate::client::Common,
    /// URL towards the broker.
    #[arg(long)]
    url: Option<String>,
    /// Name used to find the default connection URL on the acceptor list.
    /// If an acceptor with that name cannot be found the CLI will look for
    /// a connector with the same name.
    // XmlDataImporter connects to --url (or --host) all the same.
    #[arg(long)]
    acceptor: Option<String>,
    /// User used to connect.
    #[arg(long)]
    user: Option<String>,
    /// Password used to connect.
    #[arg(long)]
    password: Option<String>,
    /// The host used to import the data. Default: null.
    #[arg(long, hide = true)]
    host: Option<String>,
    /// The port used to import the data. Default: 61616.
    #[arg(long, default_value_t = 61616, hide = true)]
    port: u16,
    /// Import every message using a single transction. If anything goes wrong
    /// during the process the entire import will be aborted. Default: false.
    // Read by none of XmlDataImporter's command line paths.
    #[arg(long, hide = true)]
    transaction: bool,
    /// How often to commit.
    #[arg(long = "commit-interval", default_value_t = 1000, hide = true)]
    commit_interval: u64,
    /// The input file name.
    #[arg(long, required = true)]
    input: PathBuf,
    /// Sort the messages from the input (used for older versions that won't
    /// sort messages).
    #[arg(long)]
    sort: bool,
    /// Do not remove prefixes from legacy imports.
    #[arg(long = "legacy-prefixes")]
    legacy_prefixes: bool,
}

/// `PacketImpl.OLD_QUEUE_PREFIX` and `OLD_TOPIC_PREFIX`.
const OLD_QUEUE_PREFIX: &str = "jms.queue.";
const OLD_TOPIC_PREFIX: &str = "jms.topic.";
/// `FilterImpl.GENERIC_IGNORED_FILTER`.
const GENERIC_IGNORED_FILTER: &str = "__AMQX=-1";
/// `Message.HDR_ROUTE_TO_IDS`.
const HDR_ROUTE_TO_IDS: &str = "_AMQ_ROUTE_TO";

pub async fn run(args: ImportArgs) -> anyhow::Result<()> {
    // XmlDataImporter does not resolve the instance's acceptor, and takes
    // --port only along with --host.
    let url = match &args.host {
        Some(host) => format!("tcp://{host}:{}", args.port),
        None => args
            .url
            .clone()
            .unwrap_or_else(|| crate::client::DEFAULT_BROKER_URL.to_owned()),
    };
    let conn = crate::client::jms::JmsConnection::connect(
        &url,
        args.user.clone(),
        args.password.clone(),
        None,
    )
    .await?;
    let options = |auto_commit_sends| SessionOptions {
        username: args.user.clone(),
        password: args.password.clone(),
        auto_commit_sends,
        auto_commit_acks: true,
        pre_acknowledge: false,
        ack_batch_size: 0,
        ..SessionOptions::default()
    };
    let session = conn.conn.create_session(options(false)).await?;
    let management = conn.conn.create_session(options(true)).await?;
    let file = std::fs::File::open(&args.input)
        .with_context(|| format!("opening {}", args.input.display()))?;
    let mut importer = Importer {
        args: &args,
        reader: Reader::new(BufReader::new(file)),
        session,
        management,
        requestor: Requestor::open(&conn).await?,
        address_map: HashMap::new(),
        queue_ids: HashMap::new(),
        old_prefix_translation: HashMap::new(),
        message_nr: 0,
        sorted: Vec::new(),
    };
    let result = importer.process().await;
    let _ = importer.session.commit().await;
    importer.session.close().await;
    let _ = importer.management.commit().await;
    importer.management.close().await;
    importer.requestor.close().await;
    conn.close().await;
    result
}

/// A message read from the file: its exported ID, its queues.
pub(super) struct MessageInfo {
    pub(super) id: i64,
    pub(super) queues: Vec<String>,
    pub(super) message: CoreMessage,
}

struct Importer<'a, R> {
    args: &'a ImportArgs,
    reader: Reader<R>,
    session: Session,
    management: Session,
    requestor: Requestor,
    /// Queue to the address its messages are sent to.
    address_map: HashMap<String, String>,
    queue_ids: HashMap<String, i64>,
    old_prefix_translation: HashMap<String, String>,
    message_nr: u64,
    /// With `--sort`.
    sorted: Vec<MessageInfo>,
}

fn attribute<'a>(attributes: &'a [(String, String)], name: &str) -> Option<&'a str> {
    attributes
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

impl<R: std::io::BufRead> Importer<'_, R> {
    /// `processXml`.
    async fn process(&mut self) -> anyhow::Result<()> {
        loop {
            match self.reader.next_event()? {
                Event::Eof => break,
                Event::Start { name, attributes } => match name.as_str() {
                    "binding" => self.old_binding(&attributes).await?,
                    "queue-binding" => self.bind_queue(&attributes).await?,
                    "address-binding" => self.bind_address(&attributes).await?,
                    "divert-binding" => self.bind_divert(&attributes).await?,
                    "message" => self.process_message(&attributes).await?,
                    _ => {}
                },
                _ => {}
            }
        }
        if self.args.sort {
            let mut messages = std::mem::take(&mut self.sorted);
            messages.sort_by_key(|m| m.id);
            for (n, m) in messages.into_iter().enumerate() {
                self.send(&m.queues, m.message).await?;
                if (n as u64 + 1).is_multiple_of(self.args.commit_interval) {
                    self.session.commit().await?;
                }
            }
        }
        self.session.commit().await?;
        Ok(())
    }

    async fn process_message(&mut self, attributes: &[(String, String)]) -> anyhow::Result<()> {
        self.message_nr += 1;
        if self.message_nr.is_multiple_of(self.args.commit_interval) {
            eprintln!("Processed {} messages", self.message_nr);
            self.session.commit().await?;
        }
        let info = read_message(
            &mut self.reader,
            attributes,
            &self.old_prefix_translation,
            false,
        )?;
        if self.args.sort {
            self.sorted.push(info);
        } else {
            self.send(&info.queues, info.message).await?;
        }
        Ok(())
    }

    /// `sendMessage`: to the address of its first queue (created as
    /// `UndefinedQueue` if unknown), routed to its queues by ID.
    async fn send(&mut self, queues: &[String], mut message: CoreMessage) -> anyhow::Result<()> {
        let Some(first) = queues.first() else {
            return Ok(());
        };
        let destination = match self.address_map.get(first) {
            Some(d) => d.clone(),
            None => {
                self.create_undefined_queue(first, &message).await?;
                self.address_map.insert(first.clone(), first.clone());
                first.clone()
            }
        };
        let mut ids = Vec::with_capacity(queues.len() * 8);
        for q in queues {
            let id = match self.queue_ids.get(q) {
                Some(&id) => Some(id),
                None => {
                    let reply = self
                        .requestor
                        .attribute(&format!("queue.{q}"), "ID")
                        .await?;
                    let id = reply
                        .succeeded
                        .then(|| reply.result.as_ref().and_then(|r| r.as_i64()))
                        .flatten();
                    if let Some(id) = id {
                        self.queue_ids.insert(q.clone(), id);
                    }
                    id
                }
            };
            if let Some(id) = id {
                ids.extend(id.to_be_bytes());
            }
        }
        message.put_property(HDR_ROUTE_TO_IDS, PropertyValue::Bytes(ids));
        let producer = self.session.create_producer(None).await?;
        let sent = producer.send_to(&destination, message).await;
        producer.close();
        sent?;
        Ok(())
    }

    /// `createUndefinedQueue`: durable, of the message's routing type.
    async fn create_undefined_queue(
        &self,
        name: &str,
        message: &CoreMessage,
    ) -> anyhow::Result<()> {
        if self.management.queue_query(name).await?.exists {
            return Ok(());
        }
        let routing_type = match message.property("_AMQ_ROUTING_TYPE") {
            Some(PropertyValue::Byte(1)) => RoutingType::Anycast,
            _ => RoutingType::Multicast,
        };
        self.management
            .create_queue(
                QueueConfiguration::new(name)
                    .routing_type(routing_type)
                    .durable(true),
            )
            .await?;
        Ok(())
    }

    /// `bindQueue`.
    async fn bind_queue(&mut self, a: &[(String, String)]) -> anyhow::Result<()> {
        let name = attribute(a, "name").unwrap_or_default().to_owned();
        let address = attribute(a, "address").unwrap_or_default().to_owned();
        let filter = attribute(a, "filter-string").unwrap_or_default();
        let routing_type = match attribute(a, "routing-type").unwrap_or_default() {
            "ANYCAST" => RoutingType::Anycast,
            "MULTICAST" => RoutingType::Multicast,
            other => bail!("No enum constant RoutingType.{other}"),
        };
        if !self.session.queue_query(&name).await?.exists {
            let mut config = QueueConfiguration::new(&name)
                .address(&address)
                .routing_type(routing_type);
            if !filter.is_empty() {
                config = config.filter(filter);
            }
            self.session.create_queue(config).await?;
        }
        self.address_map.insert(name, address);
        Ok(())
    }

    /// `bindDivert`: re-create a divert via `createDivert(String)` on `broker`.
    async fn bind_divert(&mut self, a: &[(String, String)]) -> anyhow::Result<()> {
        let (name, json) = divert_config_json(a)?;
        let reply = self
            .requestor
            .invoke("broker", "createDivert", vec![Json::from(json)])
            .await?;
        if !reply.succeeded {
            tracing::debug!("Failed to create divert {name}: {}", reply.string());
        } else {
            tracing::debug!(
                "Created divert(name={name}, address={}, forwardingAddress={})",
                attribute(a, "address").unwrap_or_default(),
                attribute(a, "forwarding-address").unwrap_or_default()
            );
        }
        Ok(())
    }

    /// `bindAddress`.
    async fn bind_address(&mut self, a: &[(String, String)]) -> anyhow::Result<()> {
        let name = attribute(a, "name").unwrap_or_default();
        let types = attribute(a, "routing-types").unwrap_or_default();
        if !self.session.address_query(name).await?.exists {
            let mut set = Vec::new();
            for t in types.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                set.push(match t {
                    "ANYCAST" => RoutingType::Anycast,
                    "MULTICAST" => RoutingType::Multicast,
                    other => bail!("No enum constant RoutingType.{other}"),
                });
            }
            self.session.create_address(name, &set, false).await?;
        }
        Ok(())
    }

    /// `oldBinding`: a binding of an Artemis 1.x export, its `jms.queue.`
    /// and `jms.topic.` prefixes removed unless `--legacy-prefixes`.
    async fn old_binding(&mut self, a: &[(String, String)]) -> anyhow::Result<()> {
        let mut queue = attribute(a, "queue-name").unwrap_or_default().to_owned();
        let mut address = attribute(a, "address").unwrap_or_default().to_owned();
        let filter = attribute(a, "filter-string").unwrap_or_default().to_owned();
        let mut routing_type = RoutingType::Multicast;
        let keep = self.args.legacy_prefixes;
        if let Some(rest) = address.strip_prefix(OLD_QUEUE_PREFIX) {
            routing_type = RoutingType::Anycast;
            if !keep {
                address = rest.to_owned();
            }
        } else if let Some(rest) = address.strip_prefix(OLD_TOPIC_PREFIX)
            && !keep
        {
            address = rest.to_owned();
        }
        let stripped = queue
            .strip_prefix(OLD_QUEUE_PREFIX)
            .or_else(|| queue.strip_prefix(OLD_TOPIC_PREFIX))
            .map(str::to_owned);
        if let Some(new) = stripped
            && !keep
        {
            self.old_prefix_translation
                .insert(queue.clone(), new.clone());
            queue = new;
        }
        if !self.session.address_query(&address).await?.exists {
            self.session
                .create_address(&address, &[routing_type], true)
                .await?;
        }
        if filter != GENERIC_IGNORED_FILTER && !self.session.queue_query(&queue).await?.exists {
            let mut config = QueueConfiguration::new(&queue)
                .address(&address)
                .routing_type(routing_type);
            if !filter.is_empty() {
                config = config.filter(&filter);
            }
            self.session.create_queue(config).await?;
        }
        self.address_map.insert(queue, address);
        Ok(())
    }
}

/// `processMessageProperties`: a property of the type the file gives, or
/// none for an unknown type.
fn property(message: &mut CoreMessage, a: &[(String, String)]) -> anyhow::Result<()> {
    let key = attribute(a, "name").unwrap_or_default();
    let value = attribute(a, "value").filter(|v| *v != "_AMQ_NULL");
    let typed = attribute(a, "type").unwrap_or_default();
    let need = || value.with_context(|| format!("property {key}: no value"));
    let v = match typed {
        "short" => PropertyValue::Short(need()?.parse()?),
        "boolean" => PropertyValue::Bool(value.is_some_and(|v| v.eq_ignore_ascii_case("true"))),
        "byte" => PropertyValue::Byte(need()?.parse()?),
        "bytes" => match value {
            Some(v) => PropertyValue::Bytes(
                java::base64_url_decode(v)
                    .map_err(anyhow::Error::msg)
                    .context(key.to_owned())?,
            ),
            None => PropertyValue::Null,
        },
        "double" => PropertyValue::Double(need()?.parse()?),
        "float" => PropertyValue::Float(need()?.parse()?),
        "integer" => PropertyValue::Int(need()?.parse()?),
        "long" => PropertyValue::Long(need()?.parse()?),
        "simple-string" | "string" => match value {
            Some(v) => PropertyValue::String(SimpleString::from(v)),
            None => PropertyValue::Null,
        },
        _ => return Ok(()),
    };
    message.put_property(key, v);
    Ok(())
}

/// `XMLMessageImporter.readMessage`: a durable message of the exported
/// type, priority, expiration and timestamp, a new user ID if it had one,
/// its properties, queues (renamed by `translation`) and body; with
/// `decode_text`, a text message's body is its text, as
/// `XMLMessageSerializer` reads it.
pub(super) fn read_message<R: std::io::BufRead>(
    reader: &mut Reader<R>,
    attributes: &[(String, String)],
    translation: &HashMap<String, String>,
    decode_text: bool,
) -> anyhow::Result<MessageInfo> {
    let get = |n| attribute(attributes, n);
    let mut message = CoreMessage {
        message_type: match get("type").unwrap_or("default") {
            "bytes" => message_type::BYTES,
            "map" => message_type::MAP,
            "object" => message_type::OBJECT,
            "stream" => message_type::STREAM,
            "text" => message_type::TEXT,
            _ => message_type::DEFAULT,
        },
        durable: true,
        expiration: get("expiration").map_or(Ok(0), str::parse)?,
        timestamp: get("timestamp").map_or(Ok(0), str::parse)?,
        priority: get("priority").map_or(Ok(0), str::parse::<i8>)? as u8,
        ..CoreMessage::default()
    };
    if get("user-id").is_some() {
        message.set_new_user_id();
    }
    let id = get("id").map_or(Ok(0), str::parse)?;
    let text = decode_text && message.message_type == message_type::TEXT;
    let mut queues = Vec::new();
    loop {
        match reader.next_event()? {
            Event::Start { name, attributes } => match name.as_str() {
                // A large body is Base64 pieces whatever the message's
                // type (as `consumer --data` and `data exp` write it).
                "body" => {
                    let large = attribute(&attributes, "isLarge") == Some("true");
                    message.body = body(reader, text && !large)?.into();
                }
                "property" => property(&mut message, &attributes)?,
                "queue" => {
                    if let Some(q) = attribute(&attributes, "name") {
                        let q = translation.get(q).cloned().unwrap_or_else(|| q.to_owned());
                        queues.push(q);
                    }
                }
                _ => {}
            },
            Event::End { name } if name == "message" => break,
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(MessageInfo {
        id,
        queues,
        message,
    })
}

/// `getMessageBodyBytes`: the text (CDATA or not, each piece trimmed) up
/// to white space is Base64, decoded and appended, or with `text` written
/// as a text body (the text so far, each time). What follows the last
/// white space is dropped, as Artemis drops it.
fn body<R: std::io::BufRead>(reader: &mut Reader<R>, text: bool) -> anyhow::Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut chunk = String::new();
    loop {
        match reader.next_event()? {
            Event::Text(t) if is_white_space(&t) && !chunk.is_empty() => {
                if text {
                    let mut m = CoreMessage::default();
                    m.set_text(Some(&chunk));
                    body.extend_from_slice(&m.body);
                } else {
                    body.extend(
                        java::base64_url_decode(&chunk)
                            .map_err(anyhow::Error::msg)
                            .context("a message body")?,
                    );
                    chunk.clear();
                }
            }
            Event::Text(t) | Event::CData(t) => chunk.push_str(java_trim(&t)),
            Event::End { .. } | Event::Eof => break,
            Event::Start { .. } => {}
        }
    }
    Ok(body)
}

/// `String.trim`: without the characters up to U+0020 at either end.
fn java_trim(s: &str) -> &str {
    s.trim_matches(|c: char| c <= ' ')
}

/// Builds the `DivertConfiguration.toJSON()` payload from a `<divert-binding>`
/// element's attributes.
pub(super) fn divert_config_json(a: &[(String, String)]) -> anyhow::Result<(String, String)> {
    let name = attribute(a, "name").unwrap_or_default().to_owned();
    let routing_name = attribute(a, "routing-name").unwrap_or_default();
    let address = attribute(a, "address").unwrap_or_default();
    let forwarding_address = attribute(a, "forwarding-address").unwrap_or_default();
    let exclusive = attribute(a, "exclusive").is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let filter_string = attribute(a, "filter-string").unwrap_or_default();
    let routing_type = attribute(a, "routing-type");
    let transformer_class_name = attribute(a, "transformer-class-name");

    if let Some(rt) = routing_type
        && !matches!(rt, "ANYCAST" | "MULTICAST" | "STRIP" | "PASS")
    {
        bail!("No enum constant ComponentConfigurationRoutingType.{rt}");
    }

    let mut obj = Json::object();
    obj.put("name", name.as_str());
    if !routing_name.is_empty() {
        obj.put("routing-name", routing_name);
    }
    obj.put("address", address);
    obj.put("forwarding-address", forwarding_address);
    obj.put("exclusive", exclusive);
    if !filter_string.is_empty() {
        obj.put("filter-string", filter_string);
    }
    if let Some(rt) = routing_type {
        obj.put("routing-type", rt);
    }
    if let Some(cls) = transformer_class_name {
        let mut transformer = Json::object();
        transformer.put("class-name", cls);
        obj.put("transformer-configuration", transformer);
    }
    Ok((name, obj.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::xml::{Event, Reader};
    use saranga_buffer::JString;
    use saranga_journal::{Journal, JournalConfig};
    use saranga_storage::RecordCodec;
    use saranga_storage::codec::{PersistedDivertConfiguration, TransformerConfiguration};
    use saranga_storage::ids;

    #[test]
    fn divert_export_import_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let bindings_dir = dir.path().join("bindings");
        let journal_dir = dir.path().join("journal");
        let paging_dir = dir.path().join("paging");
        let large_dir = dir.path().join("large-messages");
        std::fs::create_dir_all(&bindings_dir).unwrap();
        std::fs::create_dir_all(&journal_dir).unwrap();
        std::fs::create_dir_all(&paging_dir).unwrap();
        std::fs::create_dir_all(&large_dir).unwrap();

        let divert = PersistedDivertConfiguration {
            name: Some(JString::from("myDivert")),
            address: Some(JString::from("mySourceAddress")),
            forwarding_address: Some(JString::from("myForwardAddress")),
            routing_name: Some(JString::from("myRoutingName")),
            exclusive: true,
            filter_string: Some(JString::from("myProp = 'hello'")),
            routing_type: 2, // STRIP
            transformer: Some(TransformerConfiguration {
                class_name: JString::from("org.example.MyTransformer"),
                properties: Vec::new(),
            }),
        };
        let mut cfg = JournalConfig::bindings(&bindings_dir);
        cfg.pool_size = 2;
        let journal = Journal::open(cfg).unwrap();
        journal.load_all().unwrap();
        journal
            .append_add(10, ids::DIVERT_RECORD, divert.encode(), true, None)
            .unwrap();
        journal.stop().unwrap();

        #[derive(clap::Parser)]
        struct Wrap {
            #[command(flatten)]
            args: crate::data::export::ExportArgs,
        }
        let xml_path = dir.path().join("export.xml");
        let export_args = <Wrap as clap::Parser>::parse_from([
            "exp",
            "--bindings",
            bindings_dir.to_str().unwrap(),
            "--journal",
            journal_dir.to_str().unwrap(),
            "--paging",
            paging_dir.to_str().unwrap(),
            "--large-messages",
            large_dir.to_str().unwrap(),
            "--output",
            xml_path.to_str().unwrap(),
        ])
        .args;
        crate::data::export::run(export_args).unwrap();

        let xml = std::fs::read_to_string(&xml_path).unwrap();
        assert!(xml.contains("<divert-binding "), "{xml}");
        assert!(xml.contains("name=\"myDivert\""), "{xml}");
        assert!(xml.contains("routing-name=\"myRoutingName\""), "{xml}");
        assert!(xml.contains("address=\"mySourceAddress\""), "{xml}");
        assert!(
            xml.contains("forwarding-address=\"myForwardAddress\""),
            "{xml}"
        );
        assert!(xml.contains("exclusive=\"true\""), "{xml}");
        assert!(xml.contains("filter-string=\"myProp = 'hello'\""), "{xml}");
        assert!(xml.contains("routing-type=\"STRIP\""), "{xml}");
        assert!(
            xml.contains("transformer-class-name=\"org.example.MyTransformer\""),
            "{xml}"
        );

        let mut reader = Reader::new(std::io::Cursor::new(xml.as_bytes()));
        let mut found = None;
        loop {
            match reader.next_event().unwrap() {
                Event::Eof => break,
                Event::Start { name, attributes } if name == "divert-binding" => {
                    found = Some(divert_config_json(&attributes).unwrap());
                }
                _ => {}
            }
        }
        let (divert_name, json_str) = found.expect("divert-binding element");
        assert_eq!(divert_name, "myDivert");
        let parsed = Json::parse(&json_str).unwrap();
        assert_eq!(parsed.get("name").and_then(Json::as_str), Some("myDivert"));
        assert_eq!(
            parsed.get("routing-name").and_then(Json::as_str),
            Some("myRoutingName")
        );
        assert_eq!(
            parsed.get("address").and_then(Json::as_str),
            Some("mySourceAddress")
        );
        assert_eq!(
            parsed.get("forwarding-address").and_then(Json::as_str),
            Some("myForwardAddress")
        );
        assert_eq!(parsed.get("exclusive"), Some(&Json::Bool(true)));
        assert_eq!(
            parsed.get("filter-string").and_then(Json::as_str),
            Some("myProp = 'hello'")
        );
        assert_eq!(
            parsed.get("routing-type").and_then(Json::as_str),
            Some("STRIP")
        );
        assert_eq!(
            parsed
                .get("transformer-configuration")
                .and_then(|t| t.get("class-name"))
                .and_then(Json::as_str),
            Some("org.example.MyTransformer")
        );
    }
}
