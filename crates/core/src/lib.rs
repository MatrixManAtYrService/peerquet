//! File hashing and wire formats. No I/O: everything here is a pure function
//! or a state machine, so it runs the same natively and in the browser.

pub mod bencode;
pub mod manifest;
pub mod merkle;
pub mod pointer;
pub mod wire;
