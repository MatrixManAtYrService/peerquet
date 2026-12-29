//! The peer engine.
//!
//! [`Node`] is one participant in a snapshot's swarm as a state machine: it
//! is told what happens (a peer connected, these bytes arrived, time passed)
//! and says what to do (send these bytes, drop that peer). It never touches a
//! socket or a clock, so the same code runs over WebRTC in a browser and over
//! a simulated network in tests, where every run with the same seed is the
//! same run.
//!
//! [`Session`] wraps a node for async callers: "read these bytes of this
//! file" becomes a future that resolves when peers have supplied the blocks.

mod bits;
pub mod node;
pub mod session;

pub use node::{BlockRef, Config, Event, Node, Output, PeerKey, span_len};
pub use session::{Cache, Session, Transport};
