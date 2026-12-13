//! `CallableChannels`: the channels a factory's routed call ends may reach,
//! kept for `ctx.callable()`.

use super::{CommandAction, Reply};
use crate::pb::CallableChannels;
use crate::runner::RunnerNode;

impl CommandAction for CallableChannels {
    fn handle(
        &self,
        _runner: &mut RunnerNode,
        _message: &str,
        _errors: &mut Vec<crate::Error>,
    ) -> Reply {
        crate::call::keep_callable(&self.factory_id, &self.entries_json);
        Reply {
            payload_id: "callable_channels",
            bytes: Vec::new(),
        }
    }
}
