use std::{
    collections::{hash_map, BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use crate::config::Config;
use crate::credit::Credit;
use crate::transport::Transport;
use crate::{
    ConnectionClose, Error, Frame, ResetStream, StopSending, Stream, StreamDir, StreamId,
    TransportParams, Version, MAX_FRAME_PAYLOAD,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::sync::{mpsc, watch, Notify, Semaphore};
use tokio::time::timeout;
use web_transport_proto::VarInt;
use web_transport_trait as generic;

/// A multiplexed session over a reliable transport.
#[derive(Clone)]
pub struct Session {
    is_server: bool,
    config: Config,

    outbound: mpsc::Sender<Frame>,
    outbound_priority: mpsc::UnboundedSender<Frame>,

    accept_bi: Arc<tokio::sync::Mutex<mpsc::Receiver<(SendStream, RecvStream)>>>,
    accept_uni: Arc<tokio::sync::Mutex<mpsc::Receiver<RecvStream>>>,

    create_uni: mpsc::Sender<(StreamId, SendState)>,
    create_bi: mpsc::Sender<(StreamId, SendState, RecvState)>,

    closed: watch::Sender<Option<Error>>,

    // Flow control: stream count credits (try_claim_index returns stream sequence number)
    open_bi_credit: Credit,
    open_uni_credit: Credit,

    // Shared connection-level send credit (shared with SendStreams)
    conn_send_credit: Credit,

    // Shared connection-level recv credit (shared with RecvStreams)
    conn_recv_credit: Credit,
}

/// How long frames already received are still read after a failed send.
const SEND_FAILED_GRACE: Duration = Duration::from_secs(1);

/// How long a closed session waits for one send: a peer may be slow, but not stuck.
const TEARDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// How long all queued frames may take, and then the peer to read them and close too.
const TEARDOWN_LIMIT: Duration = Duration::from_secs(60);

/// Record why the session ended; the first reason wins. `watch::Sender::send`
/// would drop it when nothing is waiting on `closed()` yet.
fn set_closed(closed: &watch::Sender<Option<Error>>, err: Error) {
    closed.send_if_modified(|current| {
        current.is_none() && {
            *current = Some(err);
            true
        }
    });
}

/// Fails once the session is closed. Otherwise a `close()` waits until the guard is dropped: a stream
/// or frame queued after it might be lost.
fn still_open(
    closed: &watch::Sender<Option<Error>>,
) -> Result<watch::Ref<'_, Option<Error>>, Error> {
    let closed = closed.borrow();
    if closed.is_some() {
        return Err(Error::Closed);
    }
    Ok(closed)
}

/// Which of the peer's stream indices have been used.
///
/// Stays within the stream limit, because an unused index gives no credit back.
#[derive(Default)]
struct UsedIds {
    next: u64,
    /// Unused ranges below `next`, as `start -> end` (exclusive).
    skipped: BTreeMap<u64, u64>,
}

impl UsedIds {
    /// True the first time `index` is named.
    fn first_use(&mut self, index: u64) -> bool {
        if index >= self.next {
            if index > self.next {
                self.skipped.insert(self.next, index);
            }
            self.next = index + 1;
            return true;
        }
        let Some((&start, &end)) = self.skipped.range(..=index).next_back() else {
            return false;
        };
        if index >= end {
            return false;
        }
        self.skipped.remove(&start);
        if start < index {
            self.skipped.insert(start, index);
        }
        if index + 1 < end {
            self.skipped.insert(index + 1, end);
        }
        true
    }
}

struct SessionState<T: Transport> {
    transport: T,
    config: Config,
    is_server: bool,

    outbound: (mpsc::Sender<Frame>, mpsc::Receiver<Frame>),
    outbound_priority: (mpsc::UnboundedSender<Frame>, mpsc::UnboundedReceiver<Frame>),
    /// Resets and FINs waiting for `n` more `outbound` frames to be sent first.
    held: VecDeque<(usize, Frame)>,

    accept_bi: mpsc::Sender<(SendStream, RecvStream)>,
    accept_uni: mpsc::Sender<RecvStream>,

    create_uni: mpsc::Receiver<(StreamId, SendState)>,
    create_bi: mpsc::Receiver<(StreamId, SendState, RecvState)>,

    send_streams: HashMap<StreamId, SendState>,
    recv_streams: HashMap<StreamId, RecvState>,

    closed: watch::Sender<Option<Error>>,
    /// Notified after every send.
    sent: Arc<Notify>,
    /// The transport refused a frame: send no more.
    send_failed: bool,

    // Flow control state
    conn_send_credit: Credit,
    conn_recv_credit: Credit,
    our_params: TransportParams,
    peer_params: TransportParams,
    params_received: bool,

    // Stream count tracking
    open_bi_credit: Credit,
    open_uni_credit: Credit,
    recv_bi_credit: Credit,
    recv_uni_credit: Credit,
    used_bi: UsedIds,
    used_uni: UsedIds,
}

impl<T: Transport> SessionState<T> {
    // `select!` drops `transport.recv()` whenever another arm wins, so it must be cancel-safe.
    async fn run(&mut self) -> Result<(), Error> {
        // QMux requires TRANSPORT_PARAMETERS as the first frame on the connection.
        if self.config.version == Version::QMux00 {
            self.send_transport_parameters().await?;
        }

        let mut closed = self.closed.subscribe();

        loop {
            tokio::select! {
                biased;
                // First, so that no run of frames, either way, can postpone teardown.
                _ = async { closed.wait_for(|err| err.is_some()).await.ok(); } => {
                    self.release_app();
                    self.flush().await?;
                    let err = closed.borrow().clone().unwrap_or(Error::Closed);
                    if let Error::ConnectionClosed { code, reason } = err.clone() {
                        self.transmit(ConnectionClose { code, reason }.into()).await?;
                    }
                    return Err(err);
                }
                // Not without room for a stream it may open: waiting for the app there would hold up
                // everything else.
                result = async {
                    self.accept_uni.reserve().await.ok();
                    self.accept_bi.reserve().await.ok();
                    self.transport.recv().await
                } => {
                    let data = result?;
                    if let Some(frame) = Frame::decode(data, self.config.version)? {
                        self.recv_frame(frame).await?;
                    }
                }
                Some((id, send)) = self.create_uni.recv() => self.register_uni(id, send),
                Some((id, send, recv)) = self.create_bi.recv() => {
                    self.register_bi(id, send, recv)
                }
                frame = self.outbound_priority.1.recv() => {
                    match frame {
                        // The end of a stream must not overtake data queued before it: the peer
                        // would take the late data for a new stream. Held, not flushed here, so
                        // that recv() is still polled between those frames.
                        Some(frame @ (Frame::ResetStream(_) | Frame::Stream(_)))
                            if !self.outbound.1.is_empty() =>
                        {
                            self.held.push_back((self.outbound.1.len(), frame));
                        }
                        Some(frame) => self.send_frame(frame).await?,
                        None => return Err(Error::Closed),
                    };
                }
                // One per turn, so that recv() is polled between held frames too.
                _ = std::future::ready(()), if self.held.front().is_some_and(|(ahead, _)| *ahead == 0) => {
                    if let Some((_, frame)) = self.held.pop_front() {
                        self.send_frame(frame).await?;
                    }
                }
                frame = self.outbound.1.recv() => {
                    match frame {
                        Some(frame) => self.send_frame(frame).await?,
                        None => return Err(Error::Closed),
                    };
                    for (ahead, _) in &mut self.held {
                        *ahead = ahead.saturating_sub(1);
                    }
                }
            }
        }
    }

    fn register_uni(&mut self, id: StreamId, send: SendState) {
        // Apply peer's stream credit if transport params already received
        if self.params_received {
            if let Some(credit) = &send.stream_credit {
                credit.increase_max(self.peer_params.initial_max_stream_data_uni);
            }
        }
        self.send_streams.insert(id, send);
    }

    fn register_bi(&mut self, id: StreamId, send: SendState, recv: RecvState) {
        if self.params_received {
            if let Some(credit) = &send.stream_credit {
                credit.increase_max(self.peer_params.initial_max_stream_data_bidi_remote);
            }
        }
        self.send_streams.insert(id, send);
        self.recv_streams.insert(id, recv);
    }

    /// Register every stream already queued by `open_uni()`/`open_bi()`.
    fn register_pending(&mut self) {
        while let Ok((id, send)) = self.create_uni.try_recv() {
            self.register_uni(id, send);
        }
        while let Ok((id, send, recv)) = self.create_bi.try_recv() {
            self.register_bi(id, send, recv);
        }
    }

    /// Send a QX_TRANSPORT_PARAMETERS frame with our defaults.
    async fn send_transport_parameters(&mut self) -> Result<(), Error> {
        let frame = Frame::TransportParameters(self.our_params.clone());
        self.transmit(frame).await
    }

    /// Put a frame on the wire. A failed send ends the session only after `SEND_FAILED_GRACE`:
    /// frames already received, maybe the peer's CONNECTION_CLOSE, must still be read.
    async fn transmit(&mut self, frame: Frame) -> Result<(), Error> {
        if self.send_failed {
            return Ok(());
        }
        let data = frame.encode(self.config.version)?;
        if let Err(err) = self.transport.send(data).await {
            self.send_failed = true;
            // Nothing else may ever report this failure.
            let closed = self.closed.clone();
            tokio::spawn(async move {
                tokio::time::sleep(SEND_FAILED_GRACE).await;
                set_closed(&closed, err);
            });
        }
        self.sent.notify_one();
        Ok(())
    }

    /// End every call of the app that waits, and queue nothing more. `closed` is set, so no open,
    /// write or FIN succeeds any more.
    fn release_app(&mut self) {
        self.outbound_priority.1.close();
        self.outbound.1.close();
        self.create_uni.close();
        self.create_bi.close();

        self.register_pending();
        self.open_bi_credit.close();
        self.open_uni_credit.close();
        self.conn_send_credit.close();
        self.conn_recv_credit.close();
        for send in self.send_streams.values_mut() {
            send.close_credit();
            send.inbound_stopped = mpsc::unbounded_channel().0;
        }
        // The app still gets what has arrived, and then an error.
        self.recv_streams.clear();
        self.accept_bi = mpsc::channel(1).0;
        self.accept_uni = mpsc::channel(1).0;
    }

    /// Send what was queued when the session closed.
    async fn flush(&mut self) -> Result<(), Error> {
        while let Ok(frame) = self.outbound.1.try_recv() {
            self.send_frame(frame).await?;
        }
        while let Some((_, frame)) = self.held.pop_front() {
            self.send_frame(frame).await?;
        }
        while let Ok(frame) = self.outbound_priority.1.try_recv() {
            self.send_frame(frame).await?;
        }
        Ok(())
    }

    async fn send_frame(&mut self, frame: Frame) -> Result<(), Error> {
        // A frame can be picked up before its stream is, and would then update nothing.
        self.register_pending();

        // Update our state first.
        match &frame {
            Frame::ResetStream(reset) => {
                // Gone means finished, or already reset in answer to STOP_SENDING.
                if self.send_streams.remove(&reset.id).is_none() {
                    return Ok(());
                }
            }
            Frame::Stream(stream) => {
                let len = stream.data.len() as u64;
                let Some(send) = self.send_streams.get_mut(&stream.id) else {
                    // Queued behind our reset, and nothing may follow a RESET_STREAM.
                    self.conn_send_credit.release(len);
                    return Ok(());
                };
                send.sent += len;
                if stream.fin {
                    self.send_streams.remove(&stream.id);
                }
            }
            // Late data for our own stream is recognized by its id. A peer's stream keeps
            // its entry until FIN or RESET_STREAM, or that data would look like a new stream.
            Frame::StopSending(stop) if stop.id.server_initiated() == self.is_server => {
                self.recv_streams.remove(&stop.id);
            }
            _ => {}
        };

        self.transmit(frame).await
    }

    /// Open a peer's stream and hand it to the app, unless it has been seen before.
    ///
    /// STREAM, RESET_STREAM and STOP_SENDING can each be the first frame to name it.
    fn open_peer_stream(&mut self, id: StreamId) -> Result<(), Error> {
        if self.is_server == id.server_initiated() || self.recv_streams.contains_key(&id) {
            return Ok(());
        }

        // Validate stream count limits (QMux only)
        // Per QUIC RFC 9000 §4.6, the limit applies to the stream index,
        // not the count of seen streams. A peer opening stream index N
        // implicitly opens all streams 0..N.
        if self.config.version == Version::QMux00 {
            let (credit, used) = match id.dir() {
                StreamDir::Bi => (&self.recv_bi_credit, &mut self.used_bi),
                StreamDir::Uni => (&self.recv_uni_credit, &mut self.used_uni),
            };
            if !credit.receive_up_to(id.index() + 1) {
                return Err(Error::StreamLimitExceeded);
            }
            if !used.first_use(id.index()) {
                return Ok(());
            }
        }

        let (tx, rx) = mpsc::channel(1);
        let (tx2, rx2) = mpsc::unbounded_channel();
        let queued = Arc::<Mutex<Inbound>>::default();

        // Determine initial stream recv window
        let recv_window = if self.config.version == Version::QMux00 {
            match id.dir() {
                StreamDir::Bi => self.our_params.initial_max_stream_data_bidi_remote,
                StreamDir::Uni => self.our_params.initial_max_stream_data_uni,
            }
        } else {
            u64::MAX
        };

        let recv_credit = Credit::new(recv_window);

        let slot = (self.config.version == Version::QMux00).then(|| {
            Arc::new(StreamSlot {
                dir: id.dir(),
                credit: match id.dir() {
                    StreamDir::Bi => self.recv_bi_credit.clone(),
                    StreamDir::Uni => self.recv_uni_credit.clone(),
                },
                outbound_priority: self.outbound_priority.0.clone(),
            })
        });

        let recv_backend = RecvState {
            queued: queued.clone(),
            inbound_data: tx,
            inbound_reset: tx2,
            recv_credit: recv_credit.clone(),
            _slot: slot.clone(),
        };

        let recv_frontend = RecvStream {
            id,
            queued,
            inbound_data: rx,
            inbound_reset: rx2,
            outbound_priority: self.outbound_priority.0.clone(),
            buffer: Bytes::new(),
            closed: None,
            fin: false,
            recv_credit,
            conn_recv_credit: self.conn_recv_credit.clone(),
            version: self.config.version,
            _slot: slot,
        };

        match id.dir() {
            StreamDir::Uni => {
                self.accept_uni
                    .try_send(recv_frontend)
                    .map_err(|_| Error::Closed)?;
            }
            StreamDir::Bi => {
                let (tx, rx) = mpsc::unbounded_channel();
                let send_backend = SendState {
                    inbound_stopped: tx,
                    stream_credit: if self.config.version == Version::QMux00 {
                        // Peer opened this bidi stream, so our send limit
                        // is their bidi_local (they are local to this stream)
                        Some(Credit::new(
                            self.peer_params.initial_max_stream_data_bidi_local,
                        ))
                    } else {
                        None
                    },
                    sent: 0,
                };

                let send_frontend = SendStream {
                    id,
                    outbound: self.outbound.0.clone(),
                    outbound_priority: self.outbound_priority.0.clone(),
                    inbound_stopped: rx,
                    session_closed: self.closed.clone(),
                    offset: 0,
                    closed: None,
                    fin: false,
                    stream_credit: send_backend.stream_credit.clone(),
                    conn_credit: if self.config.version == Version::QMux00 {
                        Some(self.conn_send_credit.clone())
                    } else {
                        None
                    },
                };

                self.send_streams.insert(id, send_backend);
                self.accept_bi
                    .try_send((send_frontend, recv_frontend))
                    .map_err(|_| Error::Closed)?;
            }
        };

        self.recv_streams.insert(id, recv_backend);
        Ok(())
    }

    async fn recv_frame(&mut self, frame: Frame) -> Result<(), Error> {
        match frame {
            Frame::TransportParameters(params) => {
                self.recv_transport_parameters(params)?;
            }
            Frame::Stream(stream) => {
                if stream.data.len() > MAX_FRAME_PAYLOAD {
                    return Err(Error::FrameTooLarge);
                }

                if !stream.id.can_recv(self.is_server) {
                    return Err(Error::InvalidStreamId);
                }

                // Validate receive-side flow control
                let data_len = stream.data.len() as u64;
                if data_len > 0 && !self.conn_recv_credit.receive(data_len) {
                    return Err(Error::FlowControlError);
                }

                self.open_peer_stream(stream.id)?;

                let hash_map::Entry::Occupied(e) = self.recv_streams.entry(stream.id) else {
                    // Already closed, ignore it.
                    discard(&self.conn_recv_credit, &self.outbound_priority.0, data_len);
                    return Ok(());
                };
                if data_len > 0 && !e.get().recv_credit.receive(data_len) {
                    return Err(Error::FlowControlError);
                }
                if !e.get().queue(&stream) {
                    discard(&self.conn_recv_credit, &self.outbound_priority.0, data_len);
                }
                if stream.fin {
                    e.remove();
                }
            }
            Frame::ResetStream(reset) => {
                if !reset.id.can_recv(self.is_server) {
                    return Err(Error::InvalidStreamId);
                }

                // It can be the only frame of a stream, which still uses up a stream slot.
                if self.config.version == Version::QMux00 {
                    self.open_peer_stream(reset.id)?;
                }

                if let Some(recv) = self.recv_streams.remove(&reset.id) {
                    recv.inbound_reset.send(reset).ok();
                }
            }
            Frame::StopSending(stop) => {
                if !stop.id.can_send(self.is_server) {
                    return Err(Error::InvalidStreamId);
                }

                // It can overtake the first STREAM frame of the peer's bidi stream.
                if self.config.version == Version::QMux00 && stop.id.dir() == StreamDir::Bi {
                    self.open_peer_stream(stop.id)?;
                }

                // Answer now, as QUIC does: the peer holds the stream slot until it gets
                // a FIN or RESET_STREAM, and our SendStream may be idle.
                if let Some(send) = self.send_streams.remove(&stop.id) {
                    let reset = ResetStream {
                        id: stop.id,
                        code: stop.code,
                        final_size: send.sent,
                    };
                    send.inbound_stopped.send(stop).ok();
                    self.transmit(reset.into()).await?;
                }
            }
            Frame::ConnectionClose(close) => {
                return Err(Error::ConnectionClosed {
                    code: close.code,
                    reason: close.reason,
                });
            }
            // Flow control frames
            Frame::MaxData(max) => {
                self.conn_send_credit.increase_max(max);
            }
            Frame::MaxStreamData { id, max } => {
                if let Some(send) = self.send_streams.get(&id) {
                    if let Some(credit) = &send.stream_credit {
                        credit.increase_max(max);
                    }
                }
            }
            Frame::MaxStreamsBidi(max) => {
                self.open_bi_credit.increase_max(max);
            }
            Frame::MaxStreamsUni(max) => {
                self.open_uni_credit.increase_max(max);
            }
            // Informational frames — peer is telling us they're blocked.
            // We don't need to act on these since we auto-tune windows.
            Frame::DataBlocked(_)
            | Frame::StreamDataBlocked { .. }
            | Frame::StreamsBlockedBidi(_)
            | Frame::StreamsBlockedUni(_) => {}
        }

        Ok(())
    }

    fn recv_transport_parameters(&mut self, params: TransportParams) -> Result<(), Error> {
        if self.params_received {
            // Duplicate transport parameters
            return Err(Error::FlowControlError);
        }
        self.params_received = true;

        // Set connection-level send credit from peer's initial_max_data
        self.conn_send_credit.increase_max(params.initial_max_data);

        // Set stream count limits from peer's params
        self.open_bi_credit
            .increase_max(params.initial_max_streams_bidi);
        self.open_uni_credit
            .increase_max(params.initial_max_streams_uni);

        // Update per-stream send credits for already-opened streams
        for (id, send) in &self.send_streams {
            if let Some(credit) = &send.stream_credit {
                let initial = match id.dir() {
                    StreamDir::Bi => {
                        if id.server_initiated() == self.is_server {
                            // We initiated this stream — peer's bidi_remote applies
                            params.initial_max_stream_data_bidi_remote
                        } else {
                            // Peer initiated this stream — peer's bidi_local applies
                            params.initial_max_stream_data_bidi_local
                        }
                    }
                    StreamDir::Uni => params.initial_max_stream_data_uni,
                };
                credit.increase_max(initial);
            }
        }

        self.peer_params = params;

        Ok(())
    }
}

impl Session {
    /// Create a client-side session over the given transport.
    ///
    /// Needs a Tokio runtime with the time driver enabled (`enable_time` or `enable_all`).
    pub fn connect<T: Transport>(transport: T, config: Config) -> Self {
        Self::new(transport, false, config)
    }

    /// Create a server-side session over the given transport.
    ///
    /// Needs a Tokio runtime with the time driver enabled (`enable_time` or `enable_all`).
    pub fn accept<T: Transport>(transport: T, config: Config) -> Self {
        Self::new(transport, true, config)
    }

    fn build<T: Transport>(
        transport: T,
        is_server: bool,
        config: Config,
    ) -> (Self, SessionState<T>) {
        let version = config.version;
        let our_params = config.to_transport_params();

        // A stream counts against its limit while it waits here, so on qmux-00 one place stays free.
        let queue = |limit: u64| limit.clamp(1023, Semaphore::MAX_PERMITS as u64 - 1) as usize + 1;
        let (accept_bi_tx, accept_bi_rx) = mpsc::channel(queue(config.max_streams_bidi));
        let (accept_uni_tx, accept_uni_rx) = mpsc::channel(queue(config.max_streams_uni));

        let (create_uni_tx, create_uni_rx) = mpsc::channel(8);
        let (create_bi_tx, create_bi_rx) = mpsc::channel(8);

        let (outbound_tx, outbound_rx) = mpsc::channel(8);
        let (outbound_priority_tx, outbound_priority_rx) = mpsc::unbounded_channel();

        let closed = watch::Sender::new(None);

        let open_bi_credit = Credit::new(if version == Version::QMux00 {
            0
        } else {
            u64::MAX
        });
        let open_uni_credit = Credit::new(if version == Version::QMux00 {
            0
        } else {
            u64::MAX
        });

        let conn_send_credit = Credit::new(if version == Version::QMux00 {
            0
        } else {
            u64::MAX
        });

        let conn_recv_credit = Credit::new(if version == Version::QMux00 {
            our_params.initial_max_data
        } else {
            u64::MAX
        });

        // Stream count credits for incoming streams
        let recv_bi_credit = Credit::new(if version == Version::QMux00 {
            config.max_streams_bidi
        } else {
            u64::MAX
        });
        let recv_uni_credit = Credit::new(if version == Version::QMux00 {
            config.max_streams_uni
        } else {
            u64::MAX
        });

        let backend = SessionState {
            transport,
            config: config.clone(),
            outbound: (outbound_tx.clone(), outbound_rx),
            outbound_priority: (outbound_priority_tx.clone(), outbound_priority_rx),
            held: VecDeque::new(),
            accept_bi: accept_bi_tx,
            accept_uni: accept_uni_tx,
            create_uni: create_uni_rx,
            create_bi: create_bi_rx,
            is_server,
            send_streams: HashMap::new(),
            recv_streams: HashMap::new(),
            closed: closed.clone(),
            sent: Arc::default(),
            send_failed: false,
            conn_send_credit: conn_send_credit.clone(),
            conn_recv_credit: conn_recv_credit.clone(),
            our_params: our_params.clone(),
            peer_params: TransportParams::default(),
            params_received: false,
            open_bi_credit: open_bi_credit.clone(),
            open_uni_credit: open_uni_credit.clone(),
            recv_bi_credit: recv_bi_credit.clone(),
            recv_uni_credit: recv_uni_credit.clone(),
            used_bi: UsedIds::default(),
            used_uni: UsedIds::default(),
        };

        let session = Session {
            is_server,
            config,
            outbound: outbound_tx,
            outbound_priority: outbound_priority_tx,
            accept_bi: Arc::new(tokio::sync::Mutex::new(accept_bi_rx)),
            accept_uni: Arc::new(tokio::sync::Mutex::new(accept_uni_rx)),
            create_uni: create_uni_tx,
            create_bi: create_bi_tx,
            closed,
            open_bi_credit,
            open_uni_credit,
            conn_send_credit,
            conn_recv_credit,
        };

        (session, backend)
    }

    fn new<T: Transport>(transport: T, is_server: bool, config: Config) -> Self {
        let (session, mut backend) = Self::build(transport, is_server, config);
        tokio::spawn(async move {
            let mut closed = backend.closed.subscribe();
            let sent = backend.sent.clone();
            let err = tokio::select! {
                result = backend.run() => result.err().unwrap_or(Error::Closed),
                // `run()` does not see the close while a peer that stopped reading holds up a send.
                _ = async {
                    closed.wait_for(|err| err.is_some()).await.ok();
                    // Second by second: when the process stood still, a timer is over before the
                    // socket reports that the peer has read.
                    let sending = async {
                        let mut idle = 0;
                        while idle < TEARDOWN_TIMEOUT.as_secs() {
                            let send = timeout(Duration::from_secs(1), sent.notified()).await;
                            idle = if send.is_ok() { 0 } else { idle + 1 };
                        }
                    };
                    timeout(TEARDOWN_LIMIT, sending).await.ok();
                } => Error::Closed,
            };
            // Otherwise the last send may have been cut off inside a frame, and nothing can follow that.
            let graceful = matches!(err, Error::ConnectionClosed { .. });
            set_closed(&backend.closed, err);
            backend.release_app();

            let mut transport = {
                let backend = backend; // drops every other field here
                backend.transport
            };
            // Dropping a TCP socket with unread data resets the connection, and the peer can lose
            // what it has not read, so discard until it closes too. A window update after the drop
            // does the same, so silence is no reason to stop.
            let shutdown = async {
                if graceful && transport.close().await.is_ok() {
                    while transport.recv().await.is_ok() {}
                }
            };
            timeout(TEARDOWN_LIMIT, shutdown).await.ok();
        });

        session
    }
}

/// Take a create-queue slot, then the next stream index.
///
/// Cancel safe: callers may drop an open, and a claimed index that is never queued is a gap the peer
/// counts against MAX_STREAMS.
async fn reserve_stream<'a, T>(
    credit: &Credit,
    queue: &'a mpsc::Sender<T>,
) -> Result<(u64, mpsc::Permit<'a, T>), Error> {
    loop {
        let permit = queue.reserve().await.map_err(|_| Error::Closed)?;
        if let Some(index) = credit.try_claim_index()? {
            return Ok((index, permit));
        }
        // Wait for credit without the slot, so a starved open holds up no other.
        drop(permit);
        credit.available().await?;
    }
}

impl generic::Session for Session {
    type SendStream = SendStream;
    type RecvStream = RecvStream;
    type Error = Error;

    async fn accept_uni(&self) -> Result<Self::RecvStream, Self::Error> {
        self.accept_uni
            .lock()
            .await
            .recv()
            .await
            .ok_or(Error::Closed)
    }

    async fn accept_bi(&self) -> Result<(Self::SendStream, Self::RecvStream), Self::Error> {
        self.accept_bi
            .lock()
            .await
            .recv()
            .await
            .ok_or(Error::Closed)
    }

    async fn open_uni(&self) -> Result<Self::SendStream, Self::Error> {
        // Waits for the peer's MAX_STREAMS. No await from here until the stream is queued.
        let (index, permit) = reserve_stream(&self.open_uni_credit, &self.create_uni).await?;
        let _open = still_open(&self.closed)?;
        let id = StreamId::new(index, StreamDir::Uni, self.is_server);

        let (tx, rx) = mpsc::unbounded_channel();

        let stream_credit = if self.config.version == Version::QMux00 {
            // For uni streams we initiate, peer's uni limit applies
            Some(Credit::new(0)) // Will be set when peer params arrive
        } else {
            None
        };

        let send_backend = SendState {
            inbound_stopped: tx,
            stream_credit: stream_credit.clone(),
            sent: 0,
        };
        let send_frontend = SendStream {
            id,
            outbound: self.outbound.clone(),
            outbound_priority: self.outbound_priority.clone(),
            inbound_stopped: rx,
            session_closed: self.closed.clone(),
            offset: 0,
            closed: None,
            fin: false,
            stream_credit,
            conn_credit: if self.config.version == Version::QMux00 {
                Some(self.conn_send_credit.clone())
            } else {
                None
            },
        };

        permit.send((id, send_backend));

        Ok(send_frontend)
    }

    async fn open_bi(&self) -> Result<(Self::SendStream, Self::RecvStream), Self::Error> {
        // Waits for the peer's MAX_STREAMS. No await from here until the stream is queued.
        let (index, permit) = reserve_stream(&self.open_bi_credit, &self.create_bi).await?;
        let _open = still_open(&self.closed)?;
        let id = StreamId::new(index, StreamDir::Bi, self.is_server);

        let (tx, rx) = mpsc::unbounded_channel();
        let (tx2, rx2) = mpsc::unbounded_channel();

        let stream_credit = if self.config.version == Version::QMux00 {
            // For bidi streams we initiate, peer's bidi_remote applies to our sends
            Some(Credit::new(0)) // Will be set when peer params arrive
        } else {
            None
        };

        let send_backend = SendState {
            inbound_stopped: tx,
            stream_credit: stream_credit.clone(),
            sent: 0,
        };
        let send_frontend = SendStream {
            id,
            outbound: self.outbound.clone(),
            outbound_priority: self.outbound_priority.clone(),
            inbound_stopped: rx,
            session_closed: self.closed.clone(),
            offset: 0,
            closed: None,
            fin: false,
            stream_credit,
            conn_credit: if self.config.version == Version::QMux00 {
                Some(self.conn_send_credit.clone())
            } else {
                None
            },
        };

        let (tx, rx) = mpsc::channel(1);
        let queued = Arc::<Mutex<Inbound>>::default();
        let recv_window = if self.config.version == Version::QMux00 {
            self.config.max_stream_data_bidi_local
        } else {
            u64::MAX
        };
        let recv_credit = Credit::new(recv_window);
        let recv_backend = RecvState {
            queued: queued.clone(),
            inbound_data: tx,
            inbound_reset: tx2,
            recv_credit: recv_credit.clone(),
            _slot: None, // We initiated this stream, no stream count tracking
        };
        let recv_frontend = RecvStream {
            id,
            queued,
            inbound_data: rx,
            inbound_reset: rx2,
            outbound_priority: self.outbound_priority.clone(),
            buffer: Bytes::new(),
            closed: None,
            fin: false,
            recv_credit,
            conn_recv_credit: self.conn_recv_credit.clone(),
            version: self.config.version,
            _slot: None,
        };

        permit.send((id, send_backend, recv_backend));

        Ok((send_frontend, recv_frontend))
    }

    fn close(&self, code: u32, reason: &str) {
        // `run()` sends the frame: queued from here, it could overtake data.
        set_closed(
            &self.closed,
            Error::ConnectionClosed {
                code: VarInt::from(code),
                reason: reason.to_string(),
            },
        );
    }

    async fn closed(&self) -> Self::Error {
        let mut closed = self.closed.subscribe();
        closed
            .wait_for(|err| err.is_some())
            .await
            .map(|e| e.clone().unwrap_or(Error::Closed))
            .unwrap_or(Error::Closed)
    }

    fn send_datagram(&self, _payload: Bytes) -> Result<(), Self::Error> {
        Err(Error::DatagramsUnsupported)
    }

    fn max_datagram_size(&self) -> usize {
        0
    }

    async fn recv_datagram(&self) -> Result<Bytes, Self::Error> {
        Err(Error::DatagramsUnsupported)
    }

    fn protocol(&self) -> Option<&str> {
        self.config.protocol.as_deref()
    }
}

struct SendState {
    inbound_stopped: mpsc::UnboundedSender<StopSending>,
    stream_credit: Option<Credit>,
    /// Bytes put on the wire, for the final size of a RESET_STREAM.
    sent: u64,
}

impl SendState {
    fn close_credit(&self) {
        if let Some(credit) = &self.stream_credit {
            credit.close();
        }
    }
}

/// The send half of a multiplexed stream.
pub struct SendStream {
    id: StreamId,

    outbound: mpsc::Sender<Frame>,                   // STREAM
    outbound_priority: mpsc::UnboundedSender<Frame>, // RESET_STREAM, or FIN if `outbound` is full
    inbound_stopped: mpsc::UnboundedReceiver<StopSending>,
    session_closed: watch::Sender<Option<Error>>,

    offset: u64,
    closed: Option<Error>,
    fin: bool,

    // Flow control (None for WebTransport version)
    stream_credit: Option<Credit>,
    conn_credit: Option<Credit>,
}

impl SendStream {
    fn recv_stop(&mut self, code: VarInt) -> Error {
        if let Some(error) = &self.closed {
            return error.clone();
        }

        let frame = ResetStream {
            id: self.id,
            code,
            final_size: self.offset,
        };

        let error = Error::StreamStop(code);

        self.outbound_priority.send(frame.into()).ok();
        self.closed = Some(error.clone());

        error
    }

    /// Release previously claimed credit (on send failure).
    fn release_credit(&self, amount: u64) {
        if let Some(s) = &self.stream_credit {
            s.release(amount);
        }
        if let Some(c) = &self.conn_credit {
            c.release(amount);
        }
    }

    /// Try to claim flow control credit for sending `desired` bytes.
    /// Returns the number of bytes we're allowed to send.
    async fn claim_credit(&mut self, desired: u64) -> Result<u64, Error> {
        let (stream_credit, conn_credit) = match (&self.stream_credit, &self.conn_credit) {
            (Some(s), Some(c)) => (s, c),
            _ => return Ok(desired), // No flow control
        };

        loop {
            // 1. Try to claim stream credit
            let stream_claimed = stream_credit.try_claim(desired);
            if stream_claimed == 0 {
                // Wait for stream credit or stop_sending
                tokio::select! {
                    result = stream_credit.claim(desired) => {
                        let claimed = result?;
                        // Release and retry the full loop to coordinate with conn credit
                        stream_credit.release(claimed);
                    }
                    Some(stop) = self.inbound_stopped.recv() => {
                        return Err(self.recv_stop(stop.code));
                    }
                }
                continue;
            }

            // 2. Try to claim connection credit (may get less than stream_claimed)
            let conn_claimed = conn_credit.try_claim(stream_claimed);
            if conn_claimed == 0 {
                stream_credit.release(stream_claimed);
                tokio::select! {
                    result = conn_credit.claim(1) => {
                        let claimed = result?;
                        conn_credit.release(claimed); // Release, retry full loop
                    }
                    Some(stop) = self.inbound_stopped.recv() => {
                        return Err(self.recv_stop(stop.code));
                    }
                }
                continue;
            }

            // Return excess stream credit if connection had less
            if conn_claimed < stream_claimed {
                stream_credit.release(stream_claimed - conn_claimed);
            }

            return Ok(conn_claimed);
        }
    }

    /// Like [Self::claim_credit], but returns 0 instead of waiting.
    fn try_claim_credit(&self, desired: u64) -> u64 {
        let (Some(stream), Some(conn)) = (&self.stream_credit, &self.conn_credit) else {
            return desired;
        };
        let stream_claimed = stream.try_claim(desired);
        let claimed = conn.try_claim(stream_claimed);
        stream.release(stream_claimed - claimed);
        claimed
    }

    /// Queue at most one STREAM frame from the non-empty `buf` and return its size.
    ///
    /// Cancel safe: a caller may drop a write to do other work with the stream, so bytes and credit
    /// are taken only once the frame has a queue slot, with no await after that.
    async fn send_frame<B: Buf>(&mut self, buf: &mut B) -> Result<usize, Error> {
        let desired = buf.chunk().len().min(MAX_FRAME_PAYLOAD) as u64;
        // A clone, so the slot's borrow leaves `self` free.
        let outbound = self.outbound.clone();

        loop {
            let permit = tokio::select! {
                biased;
                Some(stop) = self.inbound_stopped.recv() => {
                    return Err(self.recv_stop(stop.code));
                }
                result = outbound.reserve() => result.map_err(|_| Error::Closed)?,
            };

            let claimed = self.try_claim_credit(desired);
            if claimed > 0 {
                // Before the lock: the app's `Buf` may use this session.
                let data = buf.copy_to_bytes(claimed as usize);
                let _open = still_open(&self.session_closed)?;
                let frame = Stream {
                    id: self.id,
                    data,
                    fin: false,
                };
                permit.send(frame.into());
                self.offset += claimed;
                return Ok(claimed as usize);
            }

            // Wait for credit without the slot, so a starved stream holds up no other.
            drop(permit);
            let claimed = self.claim_credit(1).await?;
            self.release_credit(claimed);
        }
    }
}

impl Drop for SendStream {
    fn drop(&mut self) {
        if !self.fin && self.closed.is_none() {
            generic::SendStream::reset(self, 0);
        }
    }
}

impl generic::SendStream for SendStream {
    type Error = Error;

    async fn write(&mut self, mut buf: &[u8]) -> Result<usize, Self::Error> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }

        if self.fin {
            return Err(Error::StreamClosed);
        }

        if buf.is_empty() {
            return Ok(0);
        }

        // One frame only: a dropped call must not leave part of `buf` queued.
        self.send_frame(&mut buf).await
    }

    async fn write_buf<B: Buf + Send>(&mut self, buf: &mut B) -> Result<usize, Self::Error> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }

        if self.fin {
            return Err(Error::StreamClosed);
        }

        let mut total = 0;

        while buf.has_remaining() {
            total += self.send_frame(buf).await?;
        }

        Ok(total)
    }

    /// No-op: QMux does not support stream prioritization.
    fn set_priority(&mut self, _priority: u8) {}

    fn reset(&mut self, code: u32) {
        if self.fin || self.closed.is_some() {
            return;
        }

        let code = VarInt::from(code);
        let frame = ResetStream {
            id: self.id,
            code,
            final_size: self.offset,
        };

        // After a close it would only make the peer drop data that it has not read.
        if let Ok(_open) = still_open(&self.session_closed) {
            self.outbound_priority.send(frame.into()).ok();
        }
        self.closed = Some(Error::StreamReset(code));
    }

    fn finish(&mut self) -> Result<(), Self::Error> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }

        // The session has already answered STOP_SENDING, so a FIN would be dropped.
        if let Ok(stop) = self.inbound_stopped.try_recv() {
            return Err(self.recv_stop(stop.code));
        }

        let frame = Stream {
            id: self.id,
            data: Bytes::new(),
            fin: true,
        };

        let _open = still_open(&self.session_closed)?;
        // Not in a new task when the queue is full: the session might end before it gets a slot.
        if let Err(e) = self.outbound.try_send(frame.into()) {
            let queued = self.outbound_priority.send(e.into_inner());
            queued.map_err(|_| Error::Closed)?;
        }

        self.fin = true;

        Ok(())
    }

    async fn closed(&mut self) -> Result<(), Self::Error> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }

        match self.inbound_stopped.recv().await {
            Some(stop) => Err(self.recv_stop(stop.code)),
            // The session retires the send state once the FIN is on the wire; with the
            // session still open that is the clean end, not a closed session.
            None if self.fin && !self.outbound.is_closed() => Ok(()),
            None => Err(Error::Closed),
        }
    }
}

/// Received data the app has not taken yet.
///
/// Frames are joined into pieces of up to [MAX_FRAME_PAYLOAD] bytes, so the memory held does not
/// grow with the number of frames, and a chunk the app keeps holds at most one piece.
#[derive(Default)]
struct Inbound {
    pieces: VecDeque<BytesMut>,
    fin: bool,
    /// The app will read no more: drop what still arrives.
    stopped: bool,
}

pub(crate) struct RecvState {
    queued: Arc<Mutex<Inbound>>,
    /// Wakes the reader: `queued` changed.
    inbound_data: mpsc::Sender<()>,
    inbound_reset: mpsc::UnboundedSender<ResetStream>,
    recv_credit: Credit,
    _slot: Option<Arc<StreamSlot>>,
}

impl RecvState {
    /// Copies the payload, so nothing keeps the receive buffer it came from.
    ///
    /// False if the app will not read it.
    #[must_use]
    fn queue(&self, stream: &Stream) -> bool {
        {
            let mut queued = self.queued.lock().unwrap();
            if queued.stopped {
                return false;
            }
            match queued.pieces.back_mut() {
                Some(last) if last.len() + stream.data.len() <= MAX_FRAME_PAYLOAD => {
                    last.extend_from_slice(&stream.data)
                }
                _ if !stream.data.is_empty() => {
                    queued.pieces.push_back(BytesMut::from(&stream.data[..]))
                }
                _ => {}
            }
            queued.fin |= stream.fin;
        }
        // Full means a wake is already pending.
        self.inbound_data.try_send(()).ok();
        true
    }
}

/// One of the peer's streams against our limit. The app's `RecvStream` and the
/// session's `RecvState` both hold it, so the peer gets MAX_STREAMS only once the
/// stream is both dropped and over (FIN or RESET_STREAM).
struct StreamSlot {
    dir: StreamDir,
    credit: Credit,
    outbound_priority: mpsc::UnboundedSender<Frame>,
}

impl Drop for StreamSlot {
    fn drop(&mut self) {
        self.credit.consume(1, |max| {
            let frame = match self.dir {
                StreamDir::Bi => Frame::MaxStreamsBidi(max),
                StreamDir::Uni => Frame::MaxStreamsUni(max),
            };
            self.outbound_priority.send(frame).ok();
        });
    }
}

/// Give the connection window back for data nobody will read.
fn discard(conn: &Credit, outbound: &mpsc::UnboundedSender<Frame>, len: u64) {
    conn.consume(len, |max| {
        outbound.send(Frame::MaxData(max)).ok();
    });
}

/// The receive half of a multiplexed stream.
pub struct RecvStream {
    id: StreamId,
    version: Version,

    outbound_priority: mpsc::UnboundedSender<Frame>, // STOP_SENDING
    queued: Arc<Mutex<Inbound>>,
    inbound_data: mpsc::Receiver<()>,
    inbound_reset: mpsc::UnboundedReceiver<ResetStream>,

    buffer: Bytes,

    closed: Option<Error>,
    fin: bool,

    // Flow control: per-stream and connection-level recv credit
    recv_credit: Credit,
    conn_recv_credit: Credit,

    _slot: Option<Arc<StreamSlot>>,
}

impl RecvStream {
    fn recv_reset(&mut self, code: VarInt) -> Error {
        if let Some(error) = &self.closed {
            return error.clone();
        }

        self.closed = Some(Error::StreamReset(code));
        self.discard_queued();
        Error::StreamReset(code)
    }

    /// Move the oldest queued piece into the empty `buffer`.
    fn take_queued(&mut self) {
        let mut queued = self.queued.lock().unwrap();
        if let Some(piece) = queued.pieces.pop_front() {
            self.buffer = piece.freeze();
        }
        self.fin |= queued.fin;
    }

    /// Drop the data still queued and return its connection window.
    fn discard_queued(&self) {
        let pieces = std::mem::take(&mut self.queued.lock().unwrap().pieces);
        let len: usize = pieces.iter().map(BytesMut::len).sum();
        discard(&self.conn_recv_credit, &self.outbound_priority, len as u64);
    }

    /// The app will read no more: drop all unread data, now and as it arrives.
    fn discard_unread(&mut self) {
        self.queued.lock().unwrap().stopped = true;
        self.discard_queued();
        let len = std::mem::take(&mut self.buffer).len();
        discard(&self.conn_recv_credit, &self.outbound_priority, len as u64);
    }

    /// Report consumed bytes to flow control, sending window updates as needed.
    fn report_consumed(&self, len: u64) {
        if self.version != Version::QMux00 {
            return;
        }

        // Per-stream window update
        self.recv_credit.consume(len, |max| {
            let frame = Frame::MaxStreamData { id: self.id, max };
            self.outbound_priority.send(frame).ok();
        });

        // Connection-level window update
        self.conn_recv_credit.consume(len, |max| {
            self.outbound_priority.send(Frame::MaxData(max)).ok();
        });
    }
}

impl Drop for RecvStream {
    fn drop(&mut self) {
        if !self.fin && self.closed.is_none() {
            generic::RecvStream::stop(self, 0);
        }
        // A finished stream can be dropped unread too.
        self.discard_unread();
    }
}

impl generic::RecvStream for RecvStream {
    type Error = Error;

    async fn read_chunk(&mut self, max: usize) -> Result<Option<Bytes>, Self::Error> {
        loop {
            // Before `fin`, which `closed()` sets while data is still queued.
            if self.buffer.is_empty() && self.closed.is_none() {
                self.take_queued();
            }

            if !self.buffer.is_empty() {
                let to_read = max.min(self.buffer.len());
                let data = self.buffer.split_to(to_read);

                // Report consumed bytes and send window updates if needed
                self.report_consumed(to_read as u64);

                return Ok(Some(data));
            }

            // Before `fin`: `stop()` may have dropped data ahead of the end.
            if let Some(error) = &self.closed {
                return Err(error.clone());
            }

            if self.fin {
                return Ok(None);
            }

            tokio::select! {
                Some(()) = self.inbound_data.recv() => {}
                Some(reset) = self.inbound_reset.recv() => {
                    return Err(self.recv_reset(reset.code));
                }
                else => return Err(Error::Closed),
            }
        }
    }

    async fn read_buf<B: BufMut + Send>(
        &mut self,
        buf: &mut B,
    ) -> Result<Option<usize>, Self::Error> {
        if !self.buffer.is_empty() {
            let to_read = buf.remaining_mut().min(self.buffer.len());
            buf.put(self.buffer.split_to(to_read));

            self.report_consumed(to_read as u64);

            return Ok(Some(to_read));
        }

        // `None` is the end of the stream only: a full `buf` reads 0.
        Ok(self.read_chunk(buf.remaining_mut()).await?.map(|data| {
            let size = data.len();
            buf.put(data);
            size
        }))
    }

    async fn read(&mut self, mut buf: &mut [u8]) -> Result<Option<usize>, Self::Error> {
        self.read_buf(&mut buf).await
    }

    fn stop(&mut self, code: u32) {
        let code = VarInt::from(code);
        let frame = StopSending { id: self.id, code };

        self.outbound_priority.send(frame.into()).ok();
        self.closed = Some(Error::StreamStop(code));
        self.discard_unread();
    }

    async fn closed(&mut self) -> Result<(), Self::Error> {
        if let Some(error) = &self.closed {
            return Err(error.clone());
        }

        loop {
            self.fin |= self.queued.lock().unwrap().fin;
            if self.fin {
                return Ok(());
            }

            tokio::select! {
                Some(reset) = self.inbound_reset.recv() => {
                    return Err(self.recv_reset(reset.code));
                }
                Some(()) = self.inbound_data.recv() => {}
                else => {
                    return Err(Error::Closed);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;
    use web_transport_trait::{RecvStream as _, SendStream as _, Session as _};

    use super::*;

    /// The peer is the test: dropping `inbound`'s sender fails the transport.
    struct Pipe {
        inbound: mpsc::UnboundedReceiver<Bytes>,
        sent: mpsc::UnboundedSender<Bytes>,
    }

    impl Transport for Pipe {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            self.sent.send(data).map_err(|_| Error::Closed)
        }

        async fn recv(&mut self) -> Result<Bytes, Error> {
            self.inbound.recv().await.ok_or(Error::Closed)
        }

        async fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    fn connect(
        stream_credit: u64,
    ) -> (
        Session,
        mpsc::UnboundedSender<Bytes>,
        mpsc::UnboundedReceiver<Bytes>,
    ) {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, wire) = mpsc::unbounded_channel();

        let params = TransportParams {
            initial_max_data: 1 << 20,
            initial_max_streams_uni: 16,
            initial_max_streams_bidi: 1,
            initial_max_stream_data_uni: stream_credit,
            initial_max_stream_data_bidi_remote: stream_credit,
            ..Default::default()
        };
        let frame = Frame::TransportParameters(params);
        peer.send(frame.encode(Version::QMux00).unwrap()).unwrap();

        let session = Session::connect(Pipe { inbound, sent }, Config::new(Version::QMux00, None));
        (session, peer, wire)
    }

    async fn assert_write_fails(mut send: SendStream) {
        let write = tokio::time::timeout(Duration::from_secs(1), send.write(b"x")).await;
        assert!(write.expect("write hung").is_err());
    }

    // Both tests rely on the current-thread runtime: `run()` cannot take the
    // queued stream until the test awaits, and by then the transport has failed.
    #[tokio::test]
    async fn write_fails_if_session_dies_before_uni_stream_is_registered() {
        let (session, peer, _wire) = connect(0);
        let send = session.open_uni().await.unwrap();
        drop(peer);
        assert_write_fails(send).await;
    }

    #[tokio::test]
    async fn write_fails_if_session_dies_before_bidi_stream_is_registered() {
        let (session, peer, _wire) = connect(0);
        let (send, _recv) = session.open_bi().await.unwrap();
        drop(peer);
        assert_write_fails(send).await;
    }

    #[tokio::test]
    async fn teardown_does_not_wait_for_an_unpolled_open() {
        let (session, peer, _wire) = connect(0);
        let mut registered = Vec::new();
        for _ in 0..8 {
            registered.push(session.open_uni().await.unwrap());
        }

        // The queue is full, so this open parks. `run()` then drains the queue,
        // which reserves a slot for it, and it is never polled again.
        let mut parked = std::pin::pin!(session.open_uni());
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(parked.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        tokio::task::yield_now().await;

        drop(peer);
        let (unregistered, _recv) = session.open_bi().await.unwrap();

        assert_write_fails(unregistered).await;
        assert_write_fails(registered.remove(0)).await;
        let accept = tokio::time::timeout(Duration::from_secs(1), session.accept_uni()).await;
        assert!(accept.expect("accept hung").is_err());
    }

    #[tokio::test]
    async fn reset_does_not_overtake_queued_stream_data() {
        let (session, _peer, mut wire) = connect(1 << 20);
        let mut send = session.open_uni().await.unwrap();
        send.write(b"first").await.unwrap();
        send.write(b"second").await.unwrap();
        send.reset(7);

        let mut frames = Vec::new();
        while frames.len() < 3 {
            let data = tokio::time::timeout(Duration::from_secs(1), wire.recv())
                .await
                .expect("frame missing")
                .unwrap();
            match Frame::decode(data, Version::QMux00).unwrap() {
                Some(Frame::Stream(stream)) => frames.push(stream.data),
                Some(Frame::ResetStream(_)) => frames.push(Bytes::from_static(b"RESET")),
                _ => {}
            }
        }
        assert_eq!(frames, ["first", "second", "RESET"]);
    }

    async fn closed(session: &Session) -> Error {
        let closed = tokio::time::timeout(Duration::from_secs(1), session.closed()).await;
        closed.expect("closed() hung")
    }

    #[tokio::test]
    async fn closed_returns_after_a_failure_nobody_was_waiting_on() {
        let (session, peer, _wire) = connect(0);
        drop(peer);
        assert!(session.accept_uni().await.is_err()); // teardown is done
        closed(&session).await;
    }

    #[tokio::test]
    async fn closed_returns_after_close_before_run_has_started() {
        let (session, _peer, _wire) = connect(0);
        session.close(7, "bye");
        assert!(matches!(
            closed(&session).await,
            Error::ConnectionClosed { .. }
        ));
    }

    #[tokio::test]
    async fn data_in_flight_after_stop_does_not_open_a_new_stream() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let mut config = Config::new(Version::QMux00, None);
        config.max_data = 8;
        let session = Session::connect(Pipe { inbound, sent }, config);

        let send = |index, data: &'static [u8], fin| {
            let frame: Frame = Stream {
                id: StreamId::new(index, StreamDir::Uni, true),
                data: Bytes::from_static(data),
                fin,
            }
            .into();
            peer.send(frame.encode(Version::QMux00).unwrap()).unwrap();
        };

        send(0, b"a", false);
        let mut stopped = session.accept_uni().await.unwrap();
        stopped.stop(7);
        loop {
            let data = wire.recv().await.unwrap();
            if let Some(Frame::StopSending(_)) = Frame::decode(data, Version::QMux00).unwrap() {
                break;
            }
        }

        send(0, b"123456", false);
        send(0, b"", true);
        send(1, b"", true);
        let next = tokio::time::timeout(Duration::from_secs(1), session.accept_uni()).await;
        let next = next.expect("accept hung").unwrap();
        assert_eq!(next.id, StreamId::new(1, StreamDir::Uni, true));

        // The discarded bytes went back to the connection window.
        let data = tokio::time::timeout(Duration::from_secs(1), wire.recv()).await;
        let frame = Frame::decode(data.expect("no MAX_DATA").unwrap(), Version::QMux00).unwrap();
        // 1 unread byte plus 6 late ones.
        assert!(matches!(frame, Some(Frame::MaxData(15))), "{frame:?}");
    }

    #[tokio::test]
    async fn fin_sent_before_registration_leaves_no_send_state() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, _wire) = mpsc::unbounded_channel();
        let config = Config::new(Version::WebTransport, None);
        let (session, mut backend) = Session::build(Pipe { inbound, sent }, false, config);

        // `run()` picks up the FIN before it has taken the stream from `create_uni`.
        let mut send = session.open_uni().await.unwrap();
        send.finish().unwrap();
        let fin = backend.outbound.1.try_recv().unwrap();
        backend.send_frame(fin).await.unwrap();
        backend.register_pending();

        assert!(backend.send_streams.is_empty());
    }

    /// Logs reads and sends in order. A frame arrives during every data or reset send.
    struct Tap {
        pipe: Pipe,
        peer: mpsc::UnboundedSender<Bytes>,
        log: mpsc::UnboundedSender<&'static str>,
    }

    impl Transport for Tap {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            let event = match Frame::decode(data, Version::QMux00)? {
                Some(Frame::Stream(_)) => "data",
                Some(Frame::ResetStream(_)) => "reset",
                _ => return Ok(()),
            };
            self.log.send(event).ok();
            let frame = Frame::DataBlocked(0).encode(Version::QMux00)?;
            self.peer.send(frame).map_err(|_| Error::Closed)
        }

        async fn recv(&mut self) -> Result<Bytes, Error> {
            let data = self.pipe.recv().await?;
            self.log.send("read").ok();
            Ok(data)
        }

        async fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn reads_continue_between_held_resets_and_the_data_ahead_of_them() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, _wire) = mpsc::unbounded_channel();
        let (log, mut events) = mpsc::unbounded_channel();
        let params = TransportParams {
            initial_max_data: 1 << 20,
            initial_max_streams_uni: 2,
            initial_max_stream_data_uni: 1 << 20,
            ..Default::default()
        };
        let frame = Frame::TransportParameters(params);
        peer.send(frame.encode(Version::QMux00).unwrap()).unwrap();
        let pipe = Pipe { inbound, sent };
        let tap = Tap { pipe, peer, log };
        let session = Session::connect(tap, Config::new(Version::QMux00, None));

        let mut first = session.open_uni().await.unwrap();
        let mut second = session.open_uni().await.unwrap();
        // Both frames and both resets are queued before `run()` gets to send any.
        first.write(b"first").await.unwrap();
        second.write(b"second").await.unwrap();
        first.reset(7);
        second.reset(7);

        let mut order = Vec::new();
        while order.len() < 8 {
            let event = timeout(Duration::from_secs(1), events.recv())
                .await
                .expect("event missing")
                .unwrap();
            // Skip the read of the peer's transport parameters.
            if !order.is_empty() || event != "read" {
                order.push(event);
            }
        }
        assert_eq!(
            order,
            ["data", "read", "data", "read", "reset", "read", "reset", "read"]
        );
    }

    #[tokio::test]
    async fn a_dropped_write_takes_nothing() {
        let (outbound, mut queued) = mpsc::channel(1);
        let (outbound_priority, _resets) = mpsc::unbounded_channel();
        let (_stop, inbound_stopped) = mpsc::unbounded_channel();
        let stream_credit = Credit::new(0);
        let conn_credit = Credit::new(2 * MAX_FRAME_PAYLOAD as u64);
        let mut stream = SendStream {
            id: StreamId::new(0, StreamDir::Uni, false),
            outbound,
            outbound_priority,
            inbound_stopped,
            session_closed: watch::Sender::new(None),
            offset: 0,
            closed: None,
            fin: false,
            stream_credit: Some(stream_credit.clone()),
            conn_credit: Some(conn_credit.clone()),
        };
        let data = vec![7u8; MAX_FRAME_PAYLOAD + 1];
        let wait = Duration::from_millis(1);

        // Out of credit: the queue slot stays free for other streams.
        assert!(timeout(wait, stream.write(&data)).await.is_err());
        assert_eq!(stream.outbound.capacity(), 1);

        // One frame per `write`.
        stream_credit.increase_max(u64::MAX >> 2);
        let written = timeout(wait, stream.write(&data))
            .await
            .expect("one frame fits");
        assert_eq!(written.unwrap(), MAX_FRAME_PAYLOAD);

        // The queue is full: a dropped write leaves the buffer and the credit alone.
        let mut buf = &data[..];
        assert!(timeout(wait, stream.write_buf(&mut buf)).await.is_err());
        assert_eq!(buf.len(), data.len());
        assert_eq!(stream.offset, MAX_FRAME_PAYLOAD as u64);
        assert_eq!(conn_credit.try_claim(u64::MAX), MAX_FRAME_PAYLOAD as u64);
        conn_credit.release(MAX_FRAME_PAYLOAD as u64);

        queued.recv().await.unwrap();
        assert_eq!(stream.write(b"x").await.unwrap(), 1);
    }

    async fn next_frame(wire: &mut mpsc::UnboundedReceiver<Bytes>) -> Frame {
        let data = timeout(Duration::from_secs(1), wire.recv()).await;
        let data = data.expect("frame missing").unwrap();
        Frame::decode(data, Version::QMux00).unwrap().unwrap()
    }

    fn deliver(peer: &mpsc::UnboundedSender<Bytes>, frame: impl Into<Frame>) {
        let frame: Frame = frame.into();
        peer.send(frame.encode(Version::QMux00).unwrap()).unwrap();
    }

    #[tokio::test]
    async fn a_lower_limit_is_ignored() {
        let (session, peer, _wire) = connect(1 << 20);
        let mut send = session.open_uni().await.unwrap();
        send.write(b"x").await.unwrap();
        let (id, max) = (send.id, 1);
        deliver(&peer, Frame::MaxData(max));
        deliver(&peer, Frame::MaxStreamData { id, max });
        deliver(&peer, Frame::MaxStreamsUni(max));
        deliver(&peer, Frame::MaxStreamsBidi(0));

        deliver(&peer, uni(0, "still open", true));
        let mut recv = session.accept_uni().await.unwrap();
        assert_eq!(recv.read_chunk(99).await.unwrap().unwrap(), "still open");
        let write = timeout(Duration::from_secs(1), send.write(b"x")).await;
        assert_eq!(write.expect("write hung").unwrap(), 1);
    }

    #[tokio::test]
    async fn stopped_peer_stream_holds_its_slot_until_fin() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let mut config = Config::new(Version::QMux00, None);
        config.max_streams_uni = 1;
        let session = Session::connect(Pipe { inbound, sent }, config);
        next_frame(&mut wire).await; // transport parameters

        let data = |index, fin| Stream {
            id: StreamId::new(index, StreamDir::Uni, true),
            data: Bytes::new(),
            fin,
        };

        deliver(&peer, data(0, false));
        drop(session.accept_uni().await.unwrap());
        assert!(matches!(next_frame(&mut wire).await, Frame::StopSending(_)));
        assert!(timeout(Duration::from_millis(50), wire.recv())
            .await
            .is_err());

        deliver(&peer, data(0, true));
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::MaxStreamsUni(2)
        ));

        // A finished stream gives its slot back on drop.
        deliver(&peer, data(1, true));
        drop(session.accept_uni().await.unwrap()); // unread, so it also stops
        assert!(matches!(next_frame(&mut wire).await, Frame::StopSending(_)));
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::MaxStreamsUni(3)
        ));
    }

    #[tokio::test]
    async fn stopping_our_own_stream_forgets_it_and_returns_late_data() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let mut config = Config::new(Version::QMux00, None);
        config.max_data = 8;
        let (session, mut backend) = Session::build(Pipe { inbound, sent }, false, config);
        backend.open_bi_credit.increase_max(1);

        let (_send, mut recv) = session.open_bi().await.unwrap();
        recv.stop(7);
        let stop = backend.outbound_priority.1.try_recv().unwrap();
        backend.send_frame(stop).await.unwrap();
        assert!(backend.recv_streams.is_empty());
        next_frame(&mut wire).await;

        let late = Stream {
            id: StreamId::new(0, StreamDir::Bi, false),
            data: Bytes::from_static(b"123456"),
            fin: false,
        };
        backend.recv_frame(late.into()).await.unwrap();
        let update = backend.outbound_priority.1.try_recv().unwrap();
        assert!(matches!(update, Frame::MaxData(14)), "{update:?}");
        drop(peer);
    }

    #[tokio::test]
    async fn stop_sending_is_answered_while_the_sender_is_idle() {
        let (session, peer, mut wire) = connect(1 << 20);
        let mut send = session.open_uni().await.unwrap();
        send.write(b"first").await.unwrap();
        next_frame(&mut wire).await; // transport parameters
        assert!(matches!(next_frame(&mut wire).await, Frame::Stream(_)));

        let stop = StopSending {
            id: send.id,
            code: VarInt::from(7u32),
        };
        deliver(&peer, stop);
        let reset = next_frame(&mut wire).await;
        assert!(
            matches!(&reset, Frame::ResetStream(r) if r.final_size == 5),
            "{reset:?}"
        );

        let write = timeout(Duration::from_secs(1), send.write(b"more")).await;
        assert!(matches!(write.unwrap(), Err(Error::StreamStop(_))));
    }

    #[tokio::test]
    async fn nothing_queued_follows_the_reset() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let config = Config::new(Version::QMux00, None);
        let (session, mut backend) = Session::build(Pipe { inbound, sent }, false, config);
        backend.open_uni_credit.increase_max(1);
        backend.conn_send_credit.increase_max(4);

        let mut send = session.open_uni().await.unwrap();
        send.stream_credit.as_ref().unwrap().increase_max(4);
        send.write(b"data").await.unwrap();

        let stop = StopSending {
            id: send.id,
            code: VarInt::from(7u32),
        };
        backend.register_pending();
        backend.recv_frame(stop.into()).await.unwrap();
        let queued = backend.outbound.1.try_recv().unwrap();
        backend.send_frame(queued).await.unwrap();
        drop(send); // resets again, which must not reach the wire
        let reset = backend.outbound_priority.1.try_recv().unwrap();
        backend.send_frame(reset).await.unwrap();

        let reset = next_frame(&mut wire).await;
        assert!(
            matches!(&reset, Frame::ResetStream(r) if r.final_size == 0),
            "{reset:?}"
        );
        assert!(wire.try_recv().is_err());
        assert_eq!(backend.conn_send_credit.try_claim(u64::MAX), 4);
    }

    #[tokio::test]
    async fn a_dropped_open_takes_nothing() {
        struct Stalled;
        impl Transport for Stalled {
            async fn send(&mut self, _data: Bytes) -> Result<(), Error> {
                std::future::pending().await
            }
            async fn recv(&mut self) -> Result<Bytes, Error> {
                std::future::pending().await
            }
            async fn close(&mut self) -> Result<(), Error> {
                Ok(())
            }
        }

        // Its task stalls sending the transport parameters, so nothing drains the create queues.
        let session = Session::connect(Stalled, Config::new(Version::QMux00, None));
        let wait = Duration::from_millis(1);

        // No credit yet: the waiting open holds no queue slot.
        let mut starved = std::pin::pin!(session.open_uni());
        assert!(timeout(wait, &mut starved).await.is_err());
        assert_eq!(session.create_uni.capacity(), 8);

        session.open_uni_credit.increase_max(100);
        session.open_bi_credit.increase_max(100);

        // Credit wakes the waiting open, which takes one of the 8 uni slots.
        let woken = timeout(wait, &mut starved).await.unwrap().unwrap();
        assert_eq!(woken.id.index(), 0);

        let mut streams = Vec::new();
        for _ in 0..7 {
            streams.push(timeout(wait, session.open_uni()).await.unwrap().unwrap());
        }
        let mut bi_streams = Vec::new();
        for _ in 0..8 {
            bi_streams.push(timeout(wait, session.open_bi()).await.unwrap().unwrap());
        }

        assert!(timeout(wait, session.open_uni()).await.is_err());
        assert!(timeout(wait, session.open_bi()).await.is_err());
        // Both hand back the next index: the dropped opens left no gap and took no credit.
        assert_eq!(session.open_uni_credit.try_claim_index().unwrap(), Some(8));
        assert_eq!(session.open_bi_credit.try_claim_index().unwrap(), Some(8));
    }

    #[tokio::test]
    async fn closed_is_ok_after_the_fin_went_out() {
        let (session, _peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut send = session.open_uni().await.unwrap();
        send.write(b"x").await.unwrap();
        send.finish().unwrap();
        next_frame(&mut wire).await; // data
        next_frame(&mut wire).await; // FIN
        let res = tokio::time::timeout(std::time::Duration::from_secs(2), send.closed())
            .await
            .expect("closed() must resolve once the FIN is sent");
        assert!(res.is_ok(), "{res:?}");
    }

    #[tokio::test]
    async fn closed_is_an_error_when_the_session_ends_after_finish() {
        let (session, _peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut send = session.open_uni().await.unwrap();
        send.write(b"x").await.unwrap();
        send.finish().unwrap();
        // Ends the session; the arm in closed() relies on field drop order to tell this apart.
        session.close(7, "bye");
        let res = tokio::time::timeout(std::time::Duration::from_secs(2), send.closed())
            .await
            .expect("closed() must resolve once the session ended");
        assert!(res.is_err(), "{res:?}");
    }

    #[tokio::test]
    async fn finish_fails_once_the_peer_stopped_the_stream() {
        let (session, peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut send = session.open_uni().await.unwrap();
        send.write(b"x").await.unwrap();
        next_frame(&mut wire).await;

        let id = StreamId::new(0, StreamDir::Uni, false);
        let code = VarInt::from(7u32);
        deliver(&peer, StopSending { id, code });
        assert!(matches!(next_frame(&mut wire).await, Frame::ResetStream(_)));

        assert!(matches!(send.finish(), Err(Error::StreamStop(c)) if c == code));
    }

    #[tokio::test]
    async fn peer_close_reason_survives_a_failed_reset() {
        let (session, peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut send = session.open_uni().await.unwrap();
        send.write(b"x").await.unwrap();
        next_frame(&mut wire).await;

        drop(wire); // the peer stops reading
        let id = StreamId::new(0, StreamDir::Uni, false);
        let code = VarInt::from(7u32);
        deliver(&peer, StopSending { id, code });
        let close = ConnectionClose {
            code,
            reason: "bye".to_string(),
        };
        deliver(&peer, close);

        let err = closed(&session).await;
        assert!(matches!(err, Error::ConnectionClosed { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn a_failed_reset_send_ends_a_session_that_recv_leaves_open() {
        let (session, peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut send = session.open_uni().await.unwrap();
        send.write(b"x").await.unwrap();
        next_frame(&mut wire).await;

        drop(wire); // sends now fail, while `peer` keeps recv() pending
        let id = StreamId::new(0, StreamDir::Uni, false);
        let code = VarInt::from(7u32);
        deliver(&peer, StopSending { id, code });

        let err = timeout(SEND_FAILED_GRACE * 5, session.closed()).await;
        assert!(matches!(err, Ok(Error::Closed)), "{err:?}");
    }

    #[tokio::test]
    async fn a_reset_can_be_the_only_frame_of_a_stream() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let mut config = Config::new(Version::QMux00, None);
        config.max_streams_uni = 1;
        let session = Session::connect(Pipe { inbound, sent }, config);
        next_frame(&mut wire).await; // transport parameters

        let reset = ResetStream {
            id: StreamId::new(0, StreamDir::Uni, true),
            code: VarInt::from(7u32),
            final_size: 0,
        };
        deliver(&peer, reset.clone());
        let mut recv = timeout(Duration::from_secs(1), session.accept_uni())
            .await
            .expect("accept hung")
            .unwrap();
        assert!(matches!(
            recv.read_chunk(1).await,
            Err(Error::StreamReset(_))
        ));
        drop(recv);
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::MaxStreamsUni(2)
        ));

        // A repeat gives nothing more back.
        deliver(&peer, reset);
        assert!(timeout(Duration::from_millis(50), wire.recv())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn stop_sending_can_be_the_first_frame_of_a_bidi_stream() {
        let (session, peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters

        let id = StreamId::new(0, StreamDir::Bi, true);
        let code = VarInt::from(7u32);
        deliver(&peer, StopSending { id, code });
        assert!(matches!(next_frame(&mut wire).await, Frame::ResetStream(_)));

        let accept = timeout(Duration::from_secs(1), session.accept_bi()).await;
        let (mut send, mut recv) = accept.expect("accept hung").unwrap();
        assert!(matches!(send.write(b"x").await, Err(Error::StreamStop(c)) if c == code));

        // The data it overtook still arrives.
        let data = Stream {
            id,
            data: Bytes::from_static(b"late"),
            fin: true,
        };
        deliver(&peer, data);
        let read = recv.read_chunk(usize::MAX).await.unwrap();
        assert_eq!(read.as_deref(), Some(&b"late"[..]));
    }

    #[tokio::test]
    async fn peer_close_reason_survives_failed_sends() {
        // The first send to fail: the transport parameters, then a STREAM frame.
        for params_sent in [false, true] {
            let (session, peer, mut wire) = connect(1 << 20);
            if params_sent {
                next_frame(&mut wire).await;
            }
            drop(wire); // the peer stops reading
            let mut send = session.open_uni().await.unwrap();
            if params_sent {
                send.write(b"x").await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            let close = ConnectionClose {
                code: VarInt::from(7u32),
                reason: "bye".to_string(),
            };
            peer.send(Frame::from(close).encode(Version::QMux00).unwrap())
                .expect("session ended at once");

            let err = closed(&session).await;
            assert!(matches!(err, Error::ConnectionClosed { .. }), "{err:?}");
        }
    }

    #[tokio::test]
    async fn inbound_frames_do_not_postpone_teardown() {
        /// Always has another frame, up to `left`.
        struct Flood {
            left: Arc<std::sync::atomic::AtomicUsize>,
            sent: mpsc::UnboundedSender<Bytes>,
        }
        impl Transport for Flood {
            async fn send(&mut self, data: Bytes) -> Result<(), Error> {
                self.sent.send(data).map_err(|_| Error::Closed)
            }
            async fn recv(&mut self) -> Result<Bytes, Error> {
                use std::sync::atomic::Ordering::SeqCst;
                // Only `run()` calls this, so load and store cannot race.
                match self.left.load(SeqCst) {
                    0 => std::future::pending::<()>().await,
                    n => self.left.store(n - 1, SeqCst),
                }
                Frame::DataBlocked(0).encode(Version::QMux00)
            }
            /// Fails, so that nothing is read and discarded after the CONNECTION_CLOSE.
            async fn close(&mut self) -> Result<(), Error> {
                Err(Error::Closed)
            }
        }

        let left = Arc::new(std::sync::atomic::AtomicUsize::new(100));
        let (sent, mut wire) = mpsc::unbounded_channel();
        let flood = Flood {
            left: left.clone(),
            sent,
        };
        let session = Session::connect(flood, Config::new(Version::QMux00, None));
        // Before `run()` has started.
        session.close(7, "bye");
        next_frame(&mut wire).await; // transport parameters
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::ConnectionClose(_)
        ));
        assert_eq!(left.load(std::sync::atomic::Ordering::SeqCst), 100);
    }

    #[tokio::test]
    async fn data_queued_before_close_is_sent_ahead_of_it() {
        let (session, _peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut send = session.open_uni().await.unwrap();
        send.write(b"first").await.unwrap();
        next_frame(&mut wire).await;

        send.write(b"last").await.unwrap();
        send.finish().unwrap();
        session.close(7, "bye");

        assert!(matches!(next_frame(&mut wire).await, Frame::Stream(s) if s.data == "last"));
        assert!(matches!(next_frame(&mut wire).await, Frame::Stream(s) if s.fin));
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::ConnectionClose(_)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn connection_close_is_the_last_frame() {
        let (session, _peer, mut wire) = connect(1 << 20);
        let mut send = session.open_uni().await.unwrap();
        next_frame(&mut wire).await; // transport parameters

        send.reset(7);
        session.close(1, "first");
        session.close(2, "second");

        assert!(matches!(next_frame(&mut wire).await, Frame::ResetStream(_)));
        assert!(
            matches!(next_frame(&mut wire).await, Frame::ConnectionClose(c) if c.reason == "first")
        );
        // The peer does not close. It may still be reading, so the transport stays for `TEARDOWN_LIMIT`.
        let early = timeout(TEARDOWN_LIMIT / 2, wire.recv()).await;
        assert!(early.is_err(), "transport dropped early");
        let end = timeout(TEARDOWN_LIMIT, wire.recv()).await;
        assert!(end.expect("transport not dropped").is_none());
    }

    #[tokio::test]
    async fn nothing_is_sent_after_the_peers_close() {
        let (session, peer, mut wire) = connect(1 << 20);
        let mut send = session.open_uni().await.unwrap();
        next_frame(&mut wire).await; // transport parameters

        send.write(b"unsent").await.unwrap();
        let (code, reason) = (VarInt::from(7u32), "bye".to_string());
        deliver(&peer, ConnectionClose { code, reason });
        drop(peer);

        let end = timeout(Duration::from_secs(1), wire.recv()).await;
        assert!(end.expect("transport not dropped").is_none());
        let end = closed(&session).await;
        assert!(matches!(end, Error::ConnectionClosed { reason, .. } if reason == "bye"));
    }

    /// Each send waits for a permit from the test.
    struct Gated {
        pipe: Pipe,
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl Transport for Gated {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            self.gate.acquire().await.unwrap().forget();
            self.pipe.send(data).await
        }

        async fn recv(&mut self) -> Result<Bytes, Error> {
            self.pipe.recv().await
        }

        async fn close(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_reset_held_behind_data_is_sent_before_the_close() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let gated = Gated {
            pipe: Pipe { inbound, sent },
            gate: gate.clone(),
        };
        let session = Session::connect(gated, Config::new(Version::QMux00, None));
        next_frame(&mut wire).await; // transport parameters
        let params = TransportParams {
            initial_max_data: 1 << 20,
            initial_max_streams_uni: 1,
            initial_max_stream_data_uni: 1 << 20,
            ..Default::default()
        };
        deliver(&peer, Frame::TransportParameters(params));

        let mut send = session.open_uni().await.unwrap();
        send.write(b"first").await.unwrap();
        send.write(b"second").await.unwrap();
        send.reset(7);
        // `run()` holds the reset and waits in the send of "first".
        while session.outbound.capacity() < 7 {
            tokio::task::yield_now().await;
        }
        session.close(7, "bye");
        gate.add_permits(4);

        for data in ["first", "second"] {
            assert!(matches!(next_frame(&mut wire).await, Frame::Stream(s) if s.data == data));
        }
        assert!(matches!(next_frame(&mut wire).await, Frame::ResetStream(_)));
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::ConnectionClose(_)
        ));
    }

    #[tokio::test]
    async fn a_fin_that_finds_the_queue_full_follows_the_data() {
        for close in [false, true] {
            let (session, _peer, mut wire) = connect(1 << 20);
            next_frame(&mut wire).await; // transport parameters
            let mut send = session.open_uni().await.unwrap();

            // `run()` cannot send any of this before the test waits for a frame.
            while session.outbound.capacity() > 0 {
                send.write(b"x").await.unwrap();
            }
            send.finish().unwrap();
            if close {
                session.close(7, "bye");
            }

            for _ in 0..session.outbound.max_capacity() {
                assert!(matches!(next_frame(&mut wire).await, Frame::Stream(s) if !s.fin));
            }
            assert!(matches!(next_frame(&mut wire).await, Frame::Stream(s) if s.fin));
            if close {
                assert!(matches!(
                    next_frame(&mut wire).await,
                    Frame::ConnectionClose(_)
                ));
            }
        }
    }

    #[tokio::test]
    async fn every_write_that_succeeds_is_sent_before_the_close() {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let gated = Gated {
            pipe: Pipe { inbound, sent },
            gate: gate.clone(),
        };
        let session = Session::connect(gated, Config::new(Version::QMux00, None));
        let params = TransportParams {
            initial_max_data: 1 << 20,
            initial_max_streams_uni: 1,
            initial_max_stream_data_uni: 1 << 20,
            ..Default::default()
        };
        deliver(&peer, Frame::TransportParameters(params));

        let mut send = session.open_uni().await.unwrap();
        let writer = tokio::spawn(async move {
            let mut written = 0;
            while let Ok(size) = send.write(b"x").await {
                written += size;
            }
            assert!(matches!(send.finish(), Err(Error::Closed)));
            written
        });
        while session.outbound.capacity() > 0 {
            tokio::task::yield_now().await;
        }
        session.close(7, "bye");

        let mut sent = 0;
        loop {
            // One by one, so that the writer sees each slot that the teardown frees.
            gate.add_permits(1);
            match next_frame(&mut wire).await {
                Frame::Stream(stream) => {
                    assert!(!stream.fin, "the end, but not all the data");
                    sent += stream.data.len();
                    assert!(sent < 100, "the writer goes on");
                }
                Frame::ConnectionClose(_) => break,
                _ => {}
            }
        }
        assert_eq!(writer.await.unwrap(), sent);
    }

    #[tokio::test]
    async fn finish_fails_on_a_closed_session() {
        for full in [false, true] {
            let (session, _peer, mut wire) = connect(1 << 20);
            next_frame(&mut wire).await; // transport parameters
            let mut send = session.open_uni().await.unwrap();
            while full && session.outbound.capacity() > 0 {
                send.write(b"x").await.unwrap();
            }

            session.close(7, "bye");
            assert!(matches!(send.finish(), Err(Error::Closed)));
            while !matches!(next_frame(&mut wire).await, Frame::ConnectionClose(_)) {}
            assert!(matches!(send.finish(), Err(Error::Closed)));
            assert!(matches!(send.write(b"x").await, Err(Error::Closed)));
        }
    }

    #[tokio::test]
    async fn finish_fails_when_the_session_is_gone_without_a_close() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, _wire) = mpsc::unbounded_channel();
        let config = Config::new(Version::WebTransport, None);
        let (session, backend) = Session::build(Pipe { inbound, sent }, false, config);
        let mut send = session.open_uni().await.unwrap();
        drop(backend); // as at the end of the runtime
        assert!(matches!(send.finish(), Err(Error::Closed)));
    }

    #[tokio::test]
    async fn open_fails_on_a_closed_session() {
        let (session, _peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        session.open_uni().await.unwrap(); // the peer's limits are here
        session.close(7, "bye");
        assert!(matches!(session.open_uni().await, Err(Error::Closed)));
        assert!(matches!(session.open_bi().await, Err(Error::Closed)));
    }

    #[tokio::test]
    async fn a_stream_that_ends_after_the_close_takes_no_data_back() {
        let (session, _peer, mut wire) = connect(1 << 20);
        next_frame(&mut wire).await; // transport parameters
        let mut streams = Vec::new();
        for data in ["reset", "dropped", "not finished"] {
            let mut send = session.open_uni().await.unwrap();
            send.write(data.as_bytes()).await.unwrap();
            streams.push(send);
        }
        session.close(7, "bye");
        streams[0].reset(7);
        assert!(streams[2].finish().is_err());
        drop(streams);

        for data in ["reset", "dropped", "not finished"] {
            assert!(matches!(next_frame(&mut wire).await, Frame::Stream(s) if s.data == data));
        }
        // No RESET_STREAM before it: the peer would drop what it has not read.
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::ConnectionClose(_)
        ));
    }

    #[tokio::test]
    async fn a_close_waits_for_what_is_being_queued() {
        /// Woken when something is queued. Then another thread tries to close the session.
        struct Closer {
            session: Session,
            closed: Mutex<Option<bool>>,
        }
        impl std::task::Wake for Closer {
            fn wake(self: Arc<Self>) {
                let session = self.session.clone();
                let close = std::thread::spawn(move || session.close(7, "bye"));
                std::thread::sleep(Duration::from_millis(50));
                *self.closed.lock().unwrap() = Some(close.is_finished());
            }
        }

        for call in 0..6 {
            let (_peer, inbound) = mpsc::unbounded_channel();
            let (sent, _wire) = mpsc::unbounded_channel();
            let config = Config::new(Version::WebTransport, None); // no credit to wait for
            let (session, mut backend) = Session::build(Pipe { inbound, sent }, false, config);
            let mut send = session.open_uni().await.unwrap();
            backend.register_pending();

            let closer = Arc::new(Closer {
                session: session.clone(),
                closed: Mutex::default(),
            });
            let waker = closer.clone().into();
            let mut cx = std::task::Context::from_waker(&waker);
            match call {
                0 => {
                    assert!(backend.create_uni.poll_recv(&mut cx).is_pending());
                    session.open_uni().await.unwrap();
                }
                1 => {
                    assert!(backend.create_bi.poll_recv(&mut cx).is_pending());
                    session.open_bi().await.unwrap();
                }
                2 => {
                    assert!(backend.outbound.1.poll_recv(&mut cx).is_pending());
                    send.write(b"x").await.unwrap();
                }
                3 => {
                    assert!(backend.outbound.1.poll_recv(&mut cx).is_pending());
                    send.finish().unwrap();
                }
                4 => {
                    while session.outbound.capacity() > 0 {
                        send.write(b"x").await.unwrap();
                    }
                    assert!(backend.outbound_priority.1.poll_recv(&mut cx).is_pending());
                    send.finish().unwrap();
                }
                _ => {
                    assert!(backend.outbound_priority.1.poll_recv(&mut cx).is_pending());
                    send.reset(7);
                }
            }
            assert_eq!(*closer.closed.lock().unwrap(), Some(false), "call {call}");
        }
    }

    #[test]
    fn a_buf_may_use_the_session_it_is_written_to() {
        /// Closes the session when its bytes are taken.
        struct Closes(Session, &'static [u8]);
        impl Buf for Closes {
            fn remaining(&self) -> usize {
                self.1.len()
            }
            fn chunk(&self) -> &[u8] {
                self.1
            }
            fn advance(&mut self, count: usize) {
                self.0.close(7, "bye");
                self.1.advance(count);
            }
        }

        // On its own thread, so that a deadlock fails the test and does not hang it.
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let (session, _peer, mut wire) = connect(1 << 20);
                next_frame(&mut wire).await; // transport parameters
                let mut send = session.open_uni().await.unwrap();
                let written = send.write_buf(&mut Closes(session, b"x")).await;
                done.send(matches!(written, Err(Error::Closed))).unwrap();
            });
        });
        assert_eq!(result.recv_timeout(Duration::from_secs(10)), Ok(true));
    }

    #[tokio::test(start_paused = true)]
    async fn a_stuck_send_does_not_hold_up_a_closed_session() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let gated = Gated {
            pipe: Pipe { inbound, sent },
            gate: Arc::new(tokio::sync::Semaphore::new(0)),
        };
        let session = Session::connect(gated, Config::new(Version::QMux00, None));
        session.close(7, "bye");

        let accept = timeout(TEARDOWN_TIMEOUT * 2, session.accept_uni()).await;
        assert!(accept.expect("teardown hung").is_err());
        assert!(wire.recv().await.is_none(), "transport not dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn a_standstill_of_the_process_does_not_cut_off_the_close() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, mut wire) = mpsc::unbounded_channel();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let gated = Gated {
            pipe: Pipe { inbound, sent },
            gate: gate.clone(),
        };
        let session = Session::connect(gated, Config::new(Version::QMux00, None));
        session.close(7, "bye");
        tokio::time::sleep(Duration::from_millis(1)).await; // the first send waits

        tokio::time::advance(TEARDOWN_TIMEOUT * 2).await;
        tokio::time::sleep(Duration::from_millis(1)).await; // the timers are over, the send is not
        gate.add_permits(2);
        next_frame(&mut wire).await; // transport parameters
        assert!(matches!(
            next_frame(&mut wire).await,
            Frame::ConnectionClose(_)
        ));
    }

    /// Each send takes 4 s, which is slow but not stuck.
    struct Slow {
        pipe: Pipe,
        closes: mpsc::UnboundedSender<()>,
    }

    impl Transport for Slow {
        async fn send(&mut self, data: Bytes) -> Result<(), Error> {
            tokio::time::sleep(Duration::from_secs(4)).await;
            self.pipe.send(data).await
        }

        async fn recv(&mut self) -> Result<Bytes, Error> {
            self.pipe.recv().await
        }

        async fn close(&mut self) -> Result<(), Error> {
            self.closes.send(()).ok();
            Ok(())
        }
    }

    fn slow_session() -> (
        Session,
        mpsc::UnboundedSender<Bytes>,
        mpsc::UnboundedReceiver<Bytes>,
        mpsc::UnboundedReceiver<()>,
    ) {
        let (peer, inbound) = mpsc::unbounded_channel();
        let (sent, wire) = mpsc::unbounded_channel();
        let (closes, closed) = mpsc::unbounded_channel();
        let pipe = Pipe { inbound, sent };
        let session = Session::connect(Slow { pipe, closes }, Config::new(Version::QMux00, None));
        (session, peer, wire, closed)
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_peer_gets_everything_and_then_the_close() {
        let (session, _peer, mut wire, mut closed) = slow_session();
        for limit in 0..8 {
            let frame = Frame::DataBlocked(limit);
            session.outbound.send(frame).await.unwrap();
        }
        session.close(7, "bye");

        let mut frames = Vec::new();
        while let Some(data) = timeout(TEARDOWN_LIMIT * 2, wire.recv())
            .await
            .expect("transport not dropped")
        {
            frames.push(Frame::decode(data, Version::QMux00).unwrap().unwrap());
        }
        assert_eq!(frames.len(), 10); // the transport parameters came first
        assert!(matches!(&frames[9], Frame::ConnectionClose(c) if c.reason == "bye"));
        assert!(closed.recv().await.is_some(), "transport not closed");
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_peer_cannot_postpone_the_end_for_good() {
        let (session, _peer, _wire, mut closed) = slow_session();
        for limit in 0..100 {
            let frame = Frame::DataBlocked(limit);
            session.outbound_priority.send(frame).unwrap();
        }
        session.close(7, "bye");

        let end = timeout(TEARDOWN_LIMIT + TEARDOWN_TIMEOUT, closed.recv()).await;
        // The last send was cut off, so nothing may follow it.
        assert!(end.expect("teardown hung").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_session_ends_the_calls_of_the_app_before_a_slow_peer_has_read_all() {
        let (session, peer, mut wire, _closed) = slow_session();
        deliver(&peer, uni(0, "", false));
        deliver(
            &peer,
            Frame::TransportParameters(TransportParams {
                initial_max_streams_uni: 3,
                initial_max_stream_data_uni: 1, // but no connection credit
                ..Default::default()
            }),
        );
        let mut recv = session.accept_uni().await.unwrap();
        let mut starved = session.open_uni().await.unwrap();
        let starved = tokio::spawn(async move { starved.write(b"x").await });
        let mut blocked = session.open_uni().await.unwrap();
        for limit in 0..7 {
            let frame = Frame::DataBlocked(limit);
            session.outbound_priority.send(frame).unwrap();
        }
        // Two streams that `run()` has registered, and one that it has not seen.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut idle = session.open_uni().await.unwrap();
        // As by writes that are never polled again.
        let _slots = session.outbound.reserve_many(8).await.unwrap();

        let calls = async {
            tokio::join!(
                async { assert!(session.accept_uni().await.is_err()) },
                async { assert!(session.accept_bi().await.is_err()) },
                async { assert!(session.open_uni().await.is_err()) },
                async { assert!(session.open_bi().await.is_err()) },
                async { assert!(recv.read_chunk(1).await.is_err()) },
                async { assert!(starved.await.unwrap().is_err()) },
                async { assert!(blocked.write(b"x").await.is_err()) },
                async { assert!(generic::SendStream::closed(&mut idle).await.is_err()) },
                async { session.close(7, "bye") },
            )
        };
        // Within one send, not all of them.
        timeout(TEARDOWN_TIMEOUT * 2, calls)
            .await
            .expect("a call waits for the peer");

        // The end of these streams is no news after the close, and must not hold it up.
        drop((recv, blocked, idle));
        let mut frames = Vec::new();
        while let Some(data) = wire.recv().await {
            frames.push(Frame::decode(data, Version::QMux00).unwrap().unwrap());
        }
        assert_eq!(frames.len(), 9); // the transport parameters came first
        assert!(matches!(frames[8], Frame::ConnectionClose(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_close_ends_an_open_that_waits_behind_unpolled_ones() {
        let (session, _peer, _wire, _closed) = slow_session();
        for limit in 0..7 {
            let frame = Frame::DataBlocked(limit);
            session.outbound_priority.send(frame).unwrap();
        }
        // As by opens that are never polled again.
        let _uni = session.create_uni.reserve_many(8).await.unwrap();
        let _bi = session.create_bi.reserve_many(8).await.unwrap();

        let opens = async {
            tokio::join!(
                async { assert!(session.open_uni().await.is_err()) },
                async { assert!(session.open_bi().await.is_err()) },
                async { session.close(7, "bye") },
            )
        };
        // Within one send, not all of them.
        timeout(TEARDOWN_TIMEOUT * 2, opens)
            .await
            .expect("an open waits for the peer");
    }

    #[tokio::test(start_paused = true)]
    async fn streams_the_app_does_not_accept_hold_up_nothing_else() {
        // The older wire has no stream limit.
        for (version, count) in [(Version::QMux00, 3000), (Version::WebTransport, 1100)] {
            let (peer, inbound) = mpsc::unbounded_channel();
            let (sent, mut wire) = mpsc::unbounded_channel();
            let mut config = Config::new(version, None);
            if version == Version::QMux00 {
                config.max_streams_uni = count;
            }
            let session = Session::connect(Pipe { inbound, sent }, config);
            let deliver = |frame: Frame| peer.send(frame.encode(version).unwrap()).unwrap();

            for index in 0..count {
                deliver(uni(index, "", true).into());
            }
            if version == Version::QMux00 {
                deliver(Frame::TransportParameters(TransportParams {
                    initial_max_data: 1,
                    initial_max_streams_uni: 1,
                    initial_max_stream_data_uni: 1,
                    ..Default::default()
                }));
            }
            let wait = Duration::from_secs(1);
            let open = timeout(wait, session.open_uni()).await;
            let mut send = open.expect("open hung").unwrap();
            send.write(b"x").await.unwrap();
            let sent = async { while !wire.recv().await.unwrap().ends_with(b"x") {} };
            timeout(wait, sent).await.expect("nothing is sent");

            for index in 0..count {
                let recv = timeout(wait, session.accept_uni()).await;
                assert_eq!(recv.expect("stream lost").unwrap().id.index(), index);
            }
        }
    }

    fn uni(index: u64, data: &'static str, fin: bool) -> Stream {
        Stream {
            id: StreamId::new(index, StreamDir::Uni, true),
            data: Bytes::from_static(data.as_bytes()),
            fin,
        }
    }

    #[tokio::test]
    async fn a_stream_id_is_accepted_only_once() {
        let (session, peer, _wire) = connect(0);

        // Lower ids may legitimately arrive after higher ones.
        for index in [4, 1, 0, 3, 2] {
            deliver(&peer, uni(index, "a", true));
        }
        deliver(&peer, uni(5, "a", false));
        deliver(
            &peer,
            ResetStream {
                id: StreamId::new(5, StreamDir::Uni, true),
                code: VarInt::from(0u32),
                final_size: 1,
            },
        );
        for index in 0..=5 {
            deliver(&peer, uni(index, "again", true));
        }
        deliver(&peer, uni(6, "a", true));

        for expected in [4, 1, 0, 3, 2, 5, 6] {
            let recv = timeout(Duration::from_secs(1), session.accept_uni()).await;
            assert_eq!(recv.unwrap().unwrap().id.index(), expected);
        }
    }

    #[tokio::test]
    async fn a_stopped_stream_drops_its_unread_data() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, _wire) = mpsc::unbounded_channel();
        let config = Config::new(Version::QMux00, None);
        let (session, mut backend) = Session::build(Pipe { inbound, sent }, false, config);

        backend.recv_frame(uni(0, "a", false).into()).await.unwrap();
        session.accept_uni().await.unwrap().stop(7);
        let stop = backend.outbound_priority.1.try_recv().unwrap();
        backend.send_frame(stop).await.unwrap();

        let recv = backend.recv_streams.values().next().unwrap();
        assert!(recv.queued.lock().unwrap().pieces.is_empty());
    }

    #[tokio::test]
    async fn unread_data_returns_the_connection_window() {
        let (_peer, inbound) = mpsc::unbounded_channel();
        let (sent, _wire) = mpsc::unbounded_channel();
        let mut config = Config::new(Version::QMux00, None);
        config.max_data = 8;
        let (session, mut backend) = Session::build(Pipe { inbound, sent }, false, config);
        backend.open_bi_credit.increase_max(1);
        let max_data = |backend: &mut SessionState<Pipe>| loop {
            match backend.outbound_priority.1.try_recv().expect("no MAX_DATA") {
                Frame::MaxData(max) => break max,
                _ => continue,
            }
        };

        // Finished, then dropped unread.
        backend
            .recv_frame(uni(0, "123456", true).into())
            .await
            .unwrap();
        let mut recv = session.accept_uni().await.unwrap();
        recv.closed().await.unwrap();
        drop(recv);
        assert_eq!(max_data(&mut backend), 14);

        // Reset, and seen through `closed()` rather than a read.
        backend
            .recv_frame(uni(1, "1234567", false).into())
            .await
            .unwrap();
        let reset = ResetStream {
            id: StreamId::new(1, StreamDir::Uni, true),
            code: VarInt::from(0u32),
            final_size: 7,
        };
        backend.recv_frame(reset.into()).await.unwrap();
        let mut recv = session.accept_uni().await.unwrap();
        assert!(recv.closed().await.is_err());
        assert_eq!(max_data(&mut backend), 21);

        // Our own stream, stopped with data queued, then more before STOP_SENDING is sent.
        let (_send, mut recv) = session.open_bi().await.unwrap();
        backend.register_pending();
        let data = |data: &'static str| Stream {
            id: StreamId::new(0, StreamDir::Bi, false),
            data: Bytes::from_static(data.as_bytes()),
            fin: false,
        };
        backend.recv_frame(data("12345678").into()).await.unwrap();
        recv.stop(7);
        assert_eq!(max_data(&mut backend), 29);
        backend.recv_frame(data("12345678").into()).await.unwrap();
        assert_eq!(max_data(&mut backend), 37);
    }

    #[tokio::test]
    async fn a_read_chunk_is_at_most_one_frame_long() {
        let (session, peer, _wire) = connect(0);
        for fin in [false, false, true] {
            let mut frame = uni(0, "", fin);
            frame.data = Bytes::from(vec![7; 10_000]);
            deliver(&peer, frame);
        }
        deliver(&peer, uni(1, "", true));

        let mut first = session.accept_uni().await.unwrap();
        session.accept_uni().await.unwrap();

        let mut total = 0;
        while let Some(chunk) = first.read_chunk(usize::MAX).await.unwrap() {
            assert!(chunk.len() <= MAX_FRAME_PAYLOAD);
            total += chunk.len();
        }
        assert_eq!(total, 30_000);
    }

    #[tokio::test]
    async fn a_full_read_buf_is_not_the_end_of_the_stream() {
        let (session, peer, _wire) = connect(0);
        deliver(&peer, uni(0, "a", true));
        let mut recv = session.accept_uni().await.unwrap();
        assert_eq!(recv.read(&mut []).await.unwrap(), Some(0));
    }

    #[tokio::test]
    async fn a_read_after_stop_is_not_the_end_of_the_stream() {
        let (session, peer, _wire) = connect(0);
        // More than one piece.
        for fin in [false, true] {
            let mut frame = uni(0, "", fin);
            frame.data = Bytes::from(vec![7; 10_000]);
            deliver(&peer, frame);
        }
        deliver(&peer, uni(1, "", true));

        let mut recv = session.accept_uni().await.unwrap();
        // Once this one arrives, everything before it has been handled.
        session.accept_uni().await.unwrap();

        recv.read_chunk(1).await.unwrap();
        recv.stop(7);
        assert!(matches!(
            recv.read_chunk(1).await,
            Err(Error::StreamStop(_))
        ));
        assert!(matches!(
            recv.read(&mut [0]).await,
            Err(Error::StreamStop(_))
        ));
    }

    #[tokio::test]
    async fn small_frames_share_one_buffer() {
        let (session, peer, _wire) = connect(0);

        for data in ["a", "", "b", "c"] {
            deliver(&peer, uni(0, data, false));
        }
        deliver(&peer, uni(0, "d", true));
        deliver(&peer, uni(1, "", true));

        let mut first = session.accept_uni().await.unwrap();
        // Once this one arrives, everything before it has been handled.
        session.accept_uni().await.unwrap();

        // Waiting for the end of the stream must not take the unread data.
        first.closed().await.unwrap();
        let data = first.read_chunk(usize::MAX).await.unwrap();
        assert_eq!(data.as_deref(), Some(&b"abcd"[..]));
        assert_eq!(first.read_chunk(usize::MAX).await.unwrap(), None);
    }

    #[tokio::test]
    async fn queued_data_does_not_hold_the_receive_buffer() {
        for version in [Version::QMux00, Version::WebTransport] {
            let (peer, inbound) = mpsc::unbounded_channel();
            let (sent, _wire) = mpsc::unbounded_channel();
            let session = Session::connect(Pipe { inbound, sent }, Config::new(version, None));

            let frame: Frame = uni(0, "x", true).into();
            let wire = frame.encode(version).unwrap();
            peer.send(wire.clone()).unwrap();

            let mut recv = session.accept_uni().await.unwrap();
            let data = recv.read_chunk(usize::MAX).await.unwrap().unwrap();
            assert_eq!(&data[..], b"x");
            assert!(!wire.as_ptr_range().contains(&data.as_ptr()), "{version:?}");
        }
    }
}
