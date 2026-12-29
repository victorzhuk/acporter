use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use serde_json::json;
use session::acp::Decision;
use session::supervisor::Fault;

use crate::ipc;

use super::{
    Class, Connection, IpcSink, Kind, Op, Terminal, fault_frame, finish_thought, lock,
    rejected_action,
};

impl Connection {
    pub(super) fn claim(
        &self,
        id: u64,
        cwd: &str,
        canonical: Option<&Path>,
        handle: &str,
        class: Class,
    ) {
        if self.duplicate(id, Class::Unclassified) {
            return;
        }
        let target = canonical.unwrap_or_else(|| Path::new(cwd));
        let reply = match self.shared.backends.acp.claim(target, handle) {
            Ok(()) => ipc::ok(id, json!({})),
            Err(fault) => fault_frame(id, &fault),
        };
        let _ = self.write(&reply, class);
    }

    /// A cancel either reaches the turn that admitted this operation's
    /// token or marks the token of an operation still waiting for
    /// admission: the supervisor binds it under the session phase lock, so
    /// it never lands on another caller's turn and never vanishes between
    /// admission and the prompt.
    pub(super) fn cancel(&self, id: u64) {
        let Some(op) = lock(&self.ops).get(&id).cloned() else {
            return;
        };
        op.cancel_thought();
        match &op.kind {
            Kind::Spawn { .. } => {
                op.abort.store(true, Ordering::Release);
                op.wake_action();
            }
            Kind::Send { handle, .. } => {
                let _ =
                    self.shared
                        .backends
                        .acp
                        .cancel_with_token(handle, &op.workspace, &op.token);
                op.wake_action();
            }
            Kind::Observe => {
                op.abort.store(true, Ordering::Release);
                op.wake_action();
            }
            Kind::PeerSend { cancel, .. } => {
                op.abort.store(true, Ordering::Release);
                cancel.cancel();
            }
            Kind::Close { .. } | Kind::Peers | Kind::Read => {}
        }
    }

    pub(super) fn decision(&self, id: u64, action: &str, decision: Decision) {
        let (reply, class) = {
            let ops = lock(&self.ops);
            match ops.get(&id) {
                Some(op) => {
                    let mut pending = lock(&op.action);
                    match pending.as_mut() {
                        Some(pending) if pending.id == action && pending.decision.is_none() => {
                            pending.decision = Some(decision.clone());
                            op.action_cv.notify_all();
                            (ipc::accepted(id, action), op.class())
                        }
                        _ => (rejected_action(id, action), op.class()),
                    }
                }
                None => (rejected_action(id, action), Class::Unclassified),
            }
        };
        let _ = self.write(&reply, class);
    }

    pub(super) fn operate(self: Arc<Self>, id: u64, op: Arc<Op>, progress: bool) {
        let mut sink = IpcSink::new(Arc::clone(&self), Arc::clone(&op), id, progress);
        let outcome = if op.abort.load(Ordering::Acquire) {
            Terminal::Fault(Fault::Cancelled)
        } else {
            match &op.kind {
                Kind::Spawn {
                    spawn,
                    prompt,
                    controller,
                } => {
                    let abort = || op.abort.load(Ordering::Acquire);
                    match self.shared.backends.acp.spawn(
                        &mut sink,
                        spawn,
                        &op.workspace,
                        prompt,
                        &abort,
                        controller.as_deref(),
                    ) {
                        Ok(turn) => Terminal::Turn {
                            handle: turn.handle,
                            stop_reason: turn.stop_reason,
                            answer: turn.answer,
                            telemetry: turn.telemetry,
                        },
                        Err(fault) => Terminal::Fault(fault),
                    }
                }
                Kind::Send { handle, prompt } => {
                    // The session phase lock owns admission: a busy session
                    // refuses the turn, and a cancel bound to this
                    // operation's token reaches exactly the turn this op
                    // started or refuses the admission instead.
                    let abort = || op.abort.load(Ordering::Acquire);
                    let result = self.shared.backends.acp.send_with_token(
                        &mut sink,
                        handle,
                        &op.workspace,
                        prompt,
                        &op.token,
                        &abort,
                    );
                    match result {
                        Ok(turn) => Terminal::Turn {
                            handle: None,
                            stop_reason: turn.stop_reason,
                            answer: turn.answer,
                            telemetry: turn.telemetry,
                        },
                        Err(fault) => Terminal::Fault(fault),
                    }
                }
                Kind::Close { handle } => {
                    match self.shared.backends.acp.close(handle, &op.workspace) {
                        Ok(()) => Terminal::Closed,
                        Err(fault) => Terminal::Fault(fault),
                    }
                }
                // Observe, read, peers and peer-send threads end themselves; operate never runs for them.
                Kind::Observe | Kind::Read | Kind::Peers | Kind::PeerSend { .. } => return,
            }
        };
        match outcome {
            Terminal::Turn {
                handle: Some(handle),
                stop_reason,
                answer,
                telemetry,
            } => {
                // The result is published before the client learns about it:
                // a claim or an EOF that arrives first can no longer find a
                // registry without its entry, and a registration that a
                // closed connection refuses closes the session here.
                let published =
                    self.shared
                        .backends
                        .acp
                        .register(self.as_ref(), &handle, op.workspace.clone());
                if !published {
                    finish_thought(self.as_ref(), &op, id, false, Instant::now());
                    let _ = self.shared.backends.acp.close_unclaimed(&handle);
                } else {
                    finish_thought(
                        self.as_ref(),
                        &op,
                        id,
                        stop_reason != "cancelled",
                        Instant::now(),
                    );
                    // A failed write closes the connection. Its disconnect sweep
                    // and explicit claims share the same ownership decision.
                    let _ = self.write(
                        &ipc::turn_reply(
                            id,
                            Some(&handle),
                            &stop_reason,
                            &answer,
                            telemetry.as_ref(),
                        ),
                        op.class(),
                    );
                }
            }
            Terminal::Turn {
                handle: None,
                stop_reason,
                answer,
                telemetry,
            } => {
                finish_thought(
                    self.as_ref(),
                    &op,
                    id,
                    stop_reason != "cancelled",
                    Instant::now(),
                );
                let _ = self.write(
                    &ipc::turn_reply(id, None, &stop_reason, &answer, telemetry.as_ref()),
                    op.class(),
                );
            }
            Terminal::Closed => {
                finish_thought(self.as_ref(), &op, id, true, Instant::now());
                let _ = self.write(&ipc::ok(id, json!({})), op.class());
            }
            Terminal::Fault(fault) => {
                finish_thought(
                    self.as_ref(),
                    &op,
                    id,
                    !matches!(fault, Fault::Cancelled),
                    Instant::now(),
                );
                let _ = self.write(&fault_frame(id, &fault), op.class());
            }
        }
    }
}
