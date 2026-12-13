use std::string::String;

use tungstenite::{Bytes, Message};

use crate::error::{OpenfeedError, OpenfeedResult};
use prost::bytes::Buf;

/// A binary WebSocket frame contains one or more length-prefixed messages.
/// Discard a malformed remainder so the next read can start on a fresh frame.
fn next_message(buffer: &mut Bytes) -> Option<OpenfeedResult<Bytes>> {
    if buffer.is_empty() {
        return None;
    }
    if buffer.remaining() >= 2 {
        let len = buffer.get_u16() as usize;
        if len <= buffer.remaining() {
            return Some(Ok(buffer.split_to(len)));
        }
    }
    *buffer = Bytes::new();
    Some(Err(OpenfeedError::DeserializeError()))
}

#[cfg(any(feature = "tokio-runtime", feature = "smol-runtime"))]
pub(crate) mod async_conn;
#[cfg(feature = "blocking")]
pub(crate) mod sync_conn;

#[cfg(any(feature = "tokio-runtime", feature = "smol-runtime"))]
pub(crate) mod runtime {
    pub(crate) use super::async_conn::AsyncConnection as ConnectionType;
    pub(crate) use futures::Stream as Feed;
}
#[cfg(feature = "blocking")]
pub(crate) mod runtime {
    pub(crate) use super::sync_conn::SyncConnection as ConnectionType;
    pub(crate) use std::iter::Iterator as Feed;
}

pub(crate) use runtime::*;

#[maybe_async::maybe_async]
pub trait Connection: Sized {
    async fn new(server: String) -> OpenfeedResult<Self>;
    async fn close(&self) -> OpenfeedResult<()>;
    async fn send(&self, msg: Message) -> OpenfeedResult<()>;
    async fn recv(&self) -> impl Feed<Item = OpenfeedResult<Bytes>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_batched_messages() {
        let mut bytes = Bytes::from_static(&[0, 1, 42, 0, 2, 7, 8]);
        assert_eq!(next_message(&mut bytes).unwrap().unwrap().as_ref(), &[42]);
        assert_eq!(next_message(&mut bytes).unwrap().unwrap().as_ref(), &[7, 8]);
        assert!(next_message(&mut bytes).is_none());
    }

    #[test]
    fn rejects_truncated_header_and_payload() {
        for mut bytes in [Bytes::from_static(&[0]), Bytes::from_static(&[0, 2, 1])] {
            assert!(matches!(
                next_message(&mut bytes),
                Some(Err(OpenfeedError::DeserializeError()))
            ));
            assert!(next_message(&mut bytes).is_none());
        }
    }
}
