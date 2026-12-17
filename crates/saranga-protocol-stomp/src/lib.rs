//! STOMP 1.0, 1.1 and 1.2 (`artemis-stomp-protocol`).

pub mod connection;
pub mod convert;
pub mod decoder;
pub mod frame;

use std::collections::HashMap;
use std::sync::Arc;

use saranga_server::protocol::{Connection, ProtocolManager, ServeFuture};
use saranga_server::{Acceptor, Broker};

/// Default `stompInitialMaxFrameSize` (4 KiB).
pub const DEFAULT_INITIAL_MAX_FRAME_SIZE: usize = 4 * 1024;
/// Default `stompMaxFrameSize` (1 MiB).
pub const DEFAULT_MAX_FRAME_SIZE: usize = 1024 * 1024;
/// Maximum configurable value for `stompInitialMaxFrameSize` and
/// `stompMaxFrameSize` (1 GiB).
pub const MAX_CONFIGURABLE_FRAME_SIZE: usize = 1024 * 1024 * 1024;

/// Validates a STOMP frame size acceptor parameter against
/// `1..=MAX_CONFIGURABLE_FRAME_SIZE` (`StompProtocolManagerFactory.validateFrameSize`).
pub fn validate_frame_size_param(
    name: &str,
    default: usize,
    params: &HashMap<String, String>,
) -> Result<usize, String> {
    let Some(raw) = params.get(name) else {
        return Ok(default);
    };
    let trimmed = raw.trim();
    match trimmed.parse::<i64>() {
        Ok(val) if (1..=MAX_CONFIGURABLE_FRAME_SIZE as i64).contains(&val) => Ok(val as usize),
        Ok(val) => Err(format!(
            "AMQ339044: Value {val} of {name} is invalid. It must be > 0 and <= {MAX_CONFIGURABLE_FRAME_SIZE}"
        )),
        Err(_) => Err(format!(
            "AMQ339044: Value {trimmed} of {name} is invalid. It must be > 0 and <= {MAX_CONFIGURABLE_FRAME_SIZE}"
        )),
    }
}

/// Validates `stompInitialMaxFrameSize` and `stompMaxFrameSize` on an acceptor's
/// parameter map, returning `(initial_max_frame_size, max_frame_size)`.
pub fn validate_acceptor_params(
    params: &HashMap<String, String>,
) -> Result<(usize, usize), String> {
    let initial = validate_frame_size_param(
        "stompInitialMaxFrameSize",
        DEFAULT_INITIAL_MAX_FRAME_SIZE,
        params,
    )?;
    let max = validate_frame_size_param("stompMaxFrameSize", DEFAULT_MAX_FRAME_SIZE, params)?;
    Ok((initial, max))
}

/// The STOMP protocol (`StompProtocolManager`).
pub struct StompProtocol;

impl StompProtocol {
    /// Validates STOMP-specific acceptor parameters (`StompProtocolManagerFactory`).
    pub fn validate_acceptor(acceptor: &Acceptor) -> Result<(), String> {
        validate_acceptor_params(&acceptor.params).map(|_| ())
    }
}

impl ProtocolManager for StompProtocol {
    fn name(&self) -> &'static str {
        "STOMP"
    }

    /// A first frame of `CONNECT` or `STOMP`.
    fn is_protocol(&self, header: &[u8]) -> bool {
        header.starts_with(b"CONNECT") || header.starts_with(b"STOMP")
    }

    fn websocket_subprotocols(&self) -> &'static [&'static str] {
        &["v10.stomp", "v11.stomp", "v12.stomp"]
    }

    fn start(&self, broker: &Arc<Broker>) -> ServeFuture {
        let broker = broker.clone();
        Box::pin(async move {
            for name in broker.acceptor_names() {
                if let Some((acceptor, _)) = broker.acceptor(&name)
                    && acceptor
                        .protocols
                        .as_ref()
                        .is_none_or(|p| p.iter().any(|n| n == "STOMP"))
                    && let Err(e) = Self::validate_acceptor(&acceptor)
                {
                    tracing::error!("AMQ222080: Error creating acceptor: {name}: {e}");
                }
            }
        })
    }

    fn serve(&self, broker: Arc<Broker>, connection: Connection) -> ServeFuture {
        Box::pin(connection::serve(broker, connection))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_stomp_frame_size_params() {
        let empty = HashMap::new();
        assert_eq!(
            validate_acceptor_params(&empty).unwrap(),
            (DEFAULT_INITIAL_MAX_FRAME_SIZE, DEFAULT_MAX_FRAME_SIZE)
        );

        let mut ok = HashMap::new();
        ok.insert("stompInitialMaxFrameSize".into(), "1".into());
        ok.insert(
            "stompMaxFrameSize".into(),
            MAX_CONFIGURABLE_FRAME_SIZE.to_string(),
        );
        assert_eq!(
            validate_acceptor_params(&ok).unwrap(),
            (1, MAX_CONFIGURABLE_FRAME_SIZE)
        );

        let too_big = (MAX_CONFIGURABLE_FRAME_SIZE + 1).to_string();
        for name in ["stompInitialMaxFrameSize", "stompMaxFrameSize"] {
            for bad in ["0", "-1", &too_big] {
                let mut params = HashMap::new();
                params.insert(name.into(), bad.into());
                let err = validate_acceptor_params(&params).unwrap_err();
                assert_eq!(
                    err,
                    format!(
                        "AMQ339044: Value {bad} of {name} is invalid. It must be > 0 and <= 1073741824"
                    )
                );
            }
        }
    }
}
