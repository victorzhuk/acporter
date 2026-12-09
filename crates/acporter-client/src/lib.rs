//! The typed client of the private acporter daemon socket.
//!
//! # The earlyHandle capability
//!
//! The hello reply of the daemon advertises `earlyHandle` when it
//! announces each spawn's session before the first turn runs.
//! [`client::Client::early_handle`] reports whether the connected
//! daemon announced it.
//!
//! # The session frame
//!
//! A daemon with the capability sends one `session` frame per spawn.
//! The frame arrives after the worker session exists, before the first
//! turn runs, and before any update of the same operation. It carries
//! the handle, the worker id, the source, the catalog agent name when
//! the spawn selected one, and a model name only when the spawn
//! confirmed one. The client routes the frame as
//! [`client::Frame::Started`]. The terminal spawn result does not
//! change.
//!
//! # The claim window
//!
//! While the spawn still runs, a claim of its announced handle answers
//! `busy`. That answer applies to a claim on the connection that
//! announced the handle. The terminal spawn reply opens the window: a
//! claim succeeds inside the 5 second deadline after that reply.
//!
//! [`Decision`] and [`Permission`] come from this crate.

pub mod client;
pub mod endpoint;
pub mod ipc;

pub use session::acp::{Decision, Permission};
