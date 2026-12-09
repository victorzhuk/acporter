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
//! announced the handle. The 5 second claim deadline starts when the
//! daemon registers the spawn result, before it writes the terminal
//! reply. A controller claims promptly after the reply arrives.

pub mod client;
pub mod endpoint;
pub mod ipc;

/// A consumer names this crate alone for the permission types:
/// [`Decision`] and [`Permission`] answer one permission request.
///
/// ```
/// use acporter_client::ipc;
/// use acporter_client::{Decision, Permission};
/// use serde_json::json;
///
/// let frame = json!({
///     "id": 7,
///     "permission": {
///         "action": "ab",
///         "toolCallId": "call_2",
///         "title": "Run tests",
///         "options": [
///             {"id": "allow", "name": "Allow", "kind": "allow_once"},
///             {"id": "reject", "name": "Reject", "kind": "reject_once"},
///         ],
///         "expiresInMs": 300000,
///     },
/// });
/// let (action, request, _) =
///     ipc::parse_permission(&frame).expect("the frame parses");
/// let answer: Decision = request.decline();
/// let Decision::Select(option) = answer else {
///     panic!("the decline answers with a select");
/// };
/// assert_eq!(option, "reject");
/// let reply = ipc::decision_frame(7, &action, &Decision::Select(option));
/// assert!(reply.contains("\"decision\":{\"option\":\"reject\"}"));
/// ```
pub use session::acp::{Decision, Permission};
