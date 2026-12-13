//! A QUIC stream's read side: the chunks the driver hands over, read as bytes.

use std::io::{self, Read};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use crossbeam::channel;
use mio::Waker;

use super::{CloseReason, EndCell, CHUNK_CHANNEL_DEPTH};

pub(super) struct ChannelReader {
    pub(super) rx: channel::Receiver<Bytes>,
    pub(super) buf: Bytes,
    // Honors `FlezhaStream::set_read_timeout` on QUIC: when set, a read that
    // waits longer than this for the next chunk returns `WouldBlock` instead
    // of blocking forever, so control-channel liveness works over QUIC.
    pub(super) read_timeout: Option<Duration>,
    // The driver's waker, so a read that makes room in a full channel resumes
    // the stream the driver suspended. `None` outside a real connection.
    pub(super) waker: Option<Arc<Waker>>,
    pub(super) end: EndCell,
}

impl ChannelReader {
    /// What a read answers once the driver let the stream go: the end of the
    /// stream for a clean finish, the reason as an error for any other end.
    fn ended(&self) -> io::Result<usize> {
        match self.end.get() {
            None | Some(CloseReason::ConnectionClosed) => Ok(0),
            Some(reason) => Err(reason.clone().into()),
        }
    }
}

impl Read for ChannelReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        // Serve from buffered chunk if available
        if !self.buf.is_empty() {
            let n = std::cmp::min(out.len(), self.buf.len());
            out[..n].copy_from_slice(&self.buf[..n]);
            self.buf = self.buf.slice(n..);
            return Ok(n);
        }

        // Buffer exhausted — wait for next chunk from driver, honoring the
        // read deadline if one is armed.
        let chunk = match self.read_timeout {
            Some(d) => match self.rx.recv_timeout(d) {
                Ok(c) => c,
                Err(channel::RecvTimeoutError::Timeout) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "QUIC read timed out",
                    ))
                }
                Err(channel::RecvTimeoutError::Disconnected) => return self.ended(),
            },
            None => match self.rx.recv() {
                Ok(c) => c,
                Err(_) => return self.ended(),
            },
        };
        // A chunk taken from a full channel makes room for the one the driver
        // holds, so the driver is woken rather than left to the 5 s keep-alive.
        // Asked after the wait, not before it: a burst can fill the channel
        // while this read waits. Only the driver adds to the channel and only
        // this read takes from it, so a full one is never missed.
        if self.rx.len() + 1 >= CHUNK_CHANNEL_DEPTH {
            if let Some(waker) = &self.waker {
                let _ = waker.wake();
            }
        }

        let n = std::cmp::min(out.len(), chunk.len());
        out[..n].copy_from_slice(&chunk[..n]);
        if n < chunk.len() {
            self.buf = chunk.slice(n..);
        }
        Ok(n)
    }
}
