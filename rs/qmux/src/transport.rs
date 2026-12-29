use bytes::Bytes;

use crate::Error;

/// Abstracts message I/O over a reliable transport.
///
/// Each `send`/`recv` operates on a single complete message (frame).
/// For WebSocket, this maps to individual WS binary messages.
/// For TCP/TLS byte streams, the transport handles frame delimiting.
pub trait Transport: Send + 'static {
    /// Send a message.
    ///
    /// Need not be cancel-safe: once it has dropped an unfinished `send`, the session only drops the
    /// transport.
    fn send(&mut self, data: Bytes) -> impl std::future::Future<Output = Result<(), Error>> + Send;

    /// Receive the next complete message. Must be cancel-safe.
    fn recv(&mut self) -> impl std::future::Future<Output = Result<Bytes, Error>> + Send;

    /// Gracefully close the transport.
    fn close(&mut self) -> impl std::future::Future<Output = Result<(), Error>> + Send;
}

// StreamTransport: message I/O over a byte stream (TCP/TLS).
// Handles QMux frame delimiting to return complete frames as Bytes.
#[cfg(feature = "tcp")]
mod stream_transport {
    use bytes::{Bytes, BytesMut};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
    use web_transport_proto::VarInt;

    use super::Transport;
    use crate::{Error, MAX_FRAME_PAYLOAD, MAX_FRAME_SIZE};

    const READ_SIZE: usize = 8 * 1024;

    pub(crate) struct StreamTransport<T> {
        reader: tokio::io::ReadHalf<T>,
        buf: BytesMut,
        writer: BufWriter<tokio::io::WriteHalf<T>>,
    }

    impl<T: AsyncRead + AsyncWrite + Send + 'static> StreamTransport<T> {
        pub fn new(stream: T) -> Self {
            let (read, write) = tokio::io::split(stream);
            Self {
                reader: read,
                buf: BytesMut::new(),
                writer: BufWriter::new(write),
            }
        }
    }

    /// Length of the QMux frame at the start of `buf`, or `None` until enough of it has arrived.
    fn frame_len(buf: &[u8]) -> Result<Option<usize>, Error> {
        let mut rest = buf;
        let mut varint = || VarInt::decode(&mut rest).ok().map(VarInt::into_inner);

        let Some(frame_type) = varint() else {
            return Ok(None);
        };

        // The varints after the type, then the cap on a length-prefixed payload, if any.
        let (fields, max) = match frame_type {
            // STREAM: id and optional offset. Without a length it can't be delimited.
            0x08..=0x0f if frame_type & 0x02 == 0 => return Err(Error::Short),
            0x08..=0x0f => (1 + (frame_type >> 2 & 1), Some(MAX_FRAME_PAYLOAD)),
            // RESET_STREAM: id, code, final_size
            0x04 => (3, None),
            // STOP_SENDING, MAX_STREAM_DATA, STREAM_DATA_BLOCKED
            0x05 | 0x11 | 0x15 => (2, None),
            // MAX_DATA, MAX_STREAMS, DATA_BLOCKED, STREAMS_BLOCKED
            0x10 | 0x12 | 0x13 | 0x14 | 0x16 | 0x17 => (1, None),
            // CONNECTION_CLOSE / APPLICATION_CLOSE: code, frame_type, reason
            0x1c | 0x1d => (2, Some(MAX_FRAME_SIZE)),
            // DATAGRAM with length (0x30 has none), QX_TRANSPORT_PARAMETERS
            0x31 | 0x3f5153300d0a0d0a => (0, Some(MAX_FRAME_SIZE)),
            _ => return Err(Error::InvalidFrameType(frame_type)),
        };

        for _ in 0..fields {
            if varint().is_none() {
                return Ok(None);
            }
        }

        let mut payload = 0;
        if let Some(max) = max {
            let Some(len) = varint() else {
                return Ok(None);
            };
            if len > max as u64 {
                return Err(Error::FrameTooLarge);
            }
            payload = len as usize;
        }

        Ok(Some(buf.len() - rest.len() + payload))
    }

    impl<T: AsyncRead + AsyncWrite + Send + 'static> Transport for StreamTransport<T> {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            self.writer.write_all(&data).await?;
            self.writer.flush().await?;
            Ok(())
        }

        // Cancel-safe: a partial frame stays in `self.buf` when this future is dropped.
        async fn recv(&mut self) -> Result<Bytes, Error> {
            loop {
                if let Some(len) = frame_len(&self.buf)?.filter(|len| *len <= self.buf.len()) {
                    // No copy here: the session copies STREAM payloads, so nothing keeps the read buffer pinned.
                    return Ok(self.buf.split_to(len).freeze());
                }

                self.buf.reserve(READ_SIZE);
                if self.reader.read_buf(&mut self.buf).await? == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
            }
        }

        async fn close(&mut self) -> Result<(), Error> {
            self.writer.shutdown().await?;
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use std::{future::Future, pin::pin, task::Poll};

        use super::*;

        #[tokio::test]
        async fn recv_keeps_a_partial_frame_when_cancelled() {
            // STREAM with offset and length: id 4, offset 1, "hello"; then MAX_DATA 7.
            let wire = [0x0e, 4, 1, 5, b'h', b'e', b'l', b'l', b'o', 0x10, 7];
            let (near, mut far) = tokio::io::duplex(64);
            let mut transport = StreamTransport::new(near);

            // Cancel a `recv()` after every byte, at each point inside the first frame.
            for byte in &wire[..8] {
                far.write_all(&[*byte]).await.unwrap();
                let mut recv = pin!(transport.recv());
                std::future::poll_fn(|cx| {
                    assert!(recv.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }

            far.write_all(&wire[8..]).await.unwrap();
            assert_eq!(transport.recv().await.unwrap()[..], wire[..9]);
            assert_eq!(transport.recv().await.unwrap()[..], wire[9..]);
            drop(far);
            assert!(transport.recv().await.is_err());
        }

        #[tokio::test]
        async fn unread_data_does_not_turn_a_close_into_a_reset() {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut peer = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            peer.write_all(&[0x10, 7]).await.unwrap(); // MAX_DATA 7
            socket.readable().await.unwrap();

            // `run()` sees the close first, so it reads nothing.
            let config = crate::Config::new(crate::Version::QMux00, None);
            let session = crate::Session::accept(StreamTransport::new(socket), config);
            web_transport_trait::Session::close(&session, 7, "bye");

            let mut wire = Vec::new();
            peer.read_to_end(&mut wire).await.expect("connection reset");
            assert!(wire.ends_with(b"bye"));
        }

        #[tokio::test(start_paused = true)]
        async fn nothing_follows_a_frame_that_was_cut_off() {
            use web_transport_trait::{SendStream, Session};

            let (near, mut far) = tokio::io::duplex(1024);
            let config = crate::Config::new(crate::Version::QMux00, None);
            let session = crate::Session::accept(StreamTransport::new(near), config.clone());
            let params = crate::Frame::TransportParameters(config.to_transport_params());
            far.write_all(&params.encode(config.version).unwrap())
                .await
                .unwrap();

            let mut send = session.open_uni().await.unwrap();
            send.write(&[7; MAX_FRAME_PAYLOAD]).await.unwrap();
            session.close(7, "bye");
            // The peer reads nothing until the session has given up.
            let limit = std::time::Duration::from_secs(10);
            let accept = tokio::time::timeout(limit, session.accept_uni()).await;
            assert!(accept.expect("teardown hung").is_err());

            let mut wire = Vec::new();
            far.read_to_end(&mut wire).await.unwrap();
            assert_eq!(wire.len(), 1024);
            assert_eq!(wire[1023], 7);
        }
    }
}

#[cfg(feature = "tcp")]
pub(crate) use stream_transport::StreamTransport;

// WsTransport: message I/O over WebSocket.
#[cfg(feature = "ws")]
mod ws_transport {
    use bytes::Bytes;
    use tokio_tungstenite::tungstenite;

    use super::Transport;
    use crate::Error;

    pub(crate) struct WsTransport<T> {
        ws: T,
    }

    impl<T> WsTransport<T>
    where
        T: futures::Stream<Item = Result<tungstenite::Message, tungstenite::Error>>
            + futures::Sink<tungstenite::Message, Error = tungstenite::Error>
            + Unpin
            + Send
            + 'static,
    {
        pub fn new(ws: T) -> Self {
            Self { ws }
        }
    }

    impl<T> Transport for WsTransport<T>
    where
        T: futures::Stream<Item = Result<tungstenite::Message, tungstenite::Error>>
            + futures::Sink<tungstenite::Message, Error = tungstenite::Error>
            + Unpin
            + Send
            + 'static,
    {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            use futures::SinkExt;

            self.ws
                .send(tungstenite::Message::Binary(data))
                .await
                .map_err(|_| Error::Closed)?;
            Ok(())
        }

        async fn recv(&mut self) -> Result<Bytes, Error> {
            use futures::StreamExt;

            loop {
                let message = self.ws.next().await.ok_or(Error::Closed)??;
                match message {
                    tungstenite::Message::Binary(data) => {
                        return Ok(data);
                    }
                    tungstenite::Message::Close(_) => {
                        return Err(Error::Closed);
                    }
                    tungstenite::Message::Ping(data) => {
                        use futures::SinkExt;
                        // A failed reply must not hide what is still to be read.
                        self.ws.send(tungstenite::Message::Pong(data)).await.ok();
                        continue;
                    }
                    tungstenite::Message::Text(_)
                    | tungstenite::Message::Pong(_)
                    | tungstenite::Message::Frame(_) => {
                        continue;
                    }
                }
            }
        }

        async fn close(&mut self) -> Result<(), Error> {
            use futures::SinkExt;
            self.ws.close().await.map_err(|_| Error::Closed)?;
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use futures::SinkExt;
        use tokio_tungstenite::WebSocketStream;
        use tungstenite::{protocol::Role, Message};

        use super::*;

        #[tokio::test]
        async fn a_failed_pong_does_not_hide_what_follows() {
            let (near, far) = tokio::io::duplex(1024);
            let mut peer = WebSocketStream::from_raw_socket(far, Role::Server, None).await;
            peer.send(Message::Ping(Bytes::new())).await.unwrap();
            peer.send(Message::Binary("last".into())).await.unwrap();
            drop(peer); // replies now fail

            let ws = WebSocketStream::from_raw_socket(near, Role::Client, None).await;
            assert_eq!(WsTransport::new(ws).recv().await.unwrap(), "last");
        }
    }
}

#[cfg(feature = "ws")]
pub(crate) use ws_transport::WsTransport;
