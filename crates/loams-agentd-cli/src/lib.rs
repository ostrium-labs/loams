//! A client of the local agent daemon (design §50 §5.4).
//!
//! - [`connect`]: find the daemon through its discovery file, dial its
//!   loopback WebSocket with its owner token and say `Hello`.
//! - [`term`]: the terminal a command writes to and asks on.
//!
//! It links the daemon's wire types and RPC client only, never the daemon:
//! a binary that uses it gains no agentd engine, harness or store crate.

pub mod connect;
pub mod term;
