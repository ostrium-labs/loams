//! `loams-fabric`: the Fabric's one binary, one role per subcommand (design §32).
//!
//! The role is **`connect`** (CC1 Task 1, D1821): native connector instances
//! over the engine's streams ([`connect`]). FL1's `ingest` and `flow` roles join
//! [`cli::Role`] when FL1 lands.
//!
//! [`cli`] is the command line.

pub mod cli;
pub mod connect;
