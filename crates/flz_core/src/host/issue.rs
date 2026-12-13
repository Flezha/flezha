//! The reference vocabulary of registration-time refusals: one variant per
//! shape a declared topology can take that the runtime cannot honour, each
//! answering its `topology.*` code. Every SDK submits its record to
//! [`super::register::check`]; a refusal's sentence is the catalogue's
//! (`crates/flz_transport/errors.json`), filled from the variant's fields, so the code
//! is the contract and the text is free to change.
//!
//! A variant here is paired with a row of `test/fixtures/reference_topologies.txt`
//! by `test/sdk_conformance/topology_check_test.exs`: a variant with no row and
//! a row with no variant both fail that test by name.

use flz_transport::errors::{ErrorModel, FlezhaError};
use serde_json::{Map, Value};

use crate::error::Code;

/// Reasons a host class declaration fails at registration time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopologyIssue {
    DuplicateChannel(String),
    NodeIdentityCollision {
        name: String,
    },
    ChannelNameTooLong {
        channel: String,
        len: usize,
        max: usize,
    },
    BranchTooFewArms {
        arms: usize,
    },
    Cycle {
        tasklet: String,
    },
    UnreachableTasklet {
        tasklet: String,
    },
    CellsForMissing {
        name: String,
    },
    KeyByOnUnkeyableTarget {
        channel: String,
        tasklet: String,
    },
    DuplicateKeyBy {
        channel: String,
    },
    TransformAfterTerminal {
        channel: String,
    },
    TransformAfterKeyBy {
        channel: String,
    },
    DanglingTransformChain {
        channel: String,
    },
    UnkeyedEdgeIntoDynamicTasklet {
        channel: String,
        tasklet: String,
    },
    MailboxCapacityZero {
        tasklet: String,
    },
    MailboxCapacityTooLarge {
        tasklet: String,
        value: usize,
    },
    DuplicatePluginOutput {
        channel: String,
    },
    /// Two plugin ends (a `sink` and a `call(...)`, or two calls) on one
    /// channel: a channel carries at most one.
    ChannelEndsTwice {
        channel: String,
    },
    /// A `:once` or `:chained` steps class declares a call end: it never
    /// reads the later message its `Response` would be.
    CallOutsidePerInputLoop {
        channel: String,
    },
    /// A factory call that may not create its callee, with no key to name
    /// the instance it reaches.
    CallWithoutKey {
        channel: String,
    },
    CallDeadlineZero {
        channel: String,
    },
    /// A routed call end listing no factory, or more than it may.
    RoutedCallWithoutFactories {
        channel: String,
        count: usize,
    },
    /// A call end whose Response channel feeds no tasklet.
    CallResponseUnread {
        channel: String,
        response: String,
    },
    ChannelNamedTwice {
        channel: String,
        named: String,
        output: String,
    },
    DuplicateOutputName {
        channel: String,
    },
    KeyedChannelWithoutPluginWire {
        channel: String,
    },
    UnservableClock {
        tasklet: String,
        clock_type: String,
    },
    UnkeyedChannelUnderEffectivelyOnce {
        channel: String,
    },
    RetryMaxZero {
        channel: String,
    },
    DroppingPolicyUnderEffectivelyOnce {
        channel: String,
        policy: String,
    },
    CorrectionWithoutEventTime {
        tasklet: String,
        clock_type: String,
    },
    CorrectionWindowZero,
    CheckpointEveryZero,
    MergeTooFewSources {
        tasklet: String,
        sources: usize,
    },
    DuplicateMergeSource {
        channel: String,
    },
    EdgeAlreadyWired {
        channel: String,
        tasklet: String,
    },
    AtCheckpointWithoutMaxDelay,
    UnknownSdkLang {
        sdk_lang: u8,
    },
    UnusableSdkVersion {
        factory_id: String,
        sdk_version: String,
    },
    NoTasklets,
    EffectivelyOnceWithoutPersistence,
    CheckpointMaxDelayZero,
    ProducerOutOfRange {
        channel: String,
        producer: u32,
        tasklets: usize,
    },
    ConsumerOutOfRange {
        channel: String,
        consumer: u32,
        tasklets: usize,
    },
    EntryChannelWithProducer {
        channel: String,
    },
    EntryChannelWithoutConsumer {
        channel: String,
    },
    InterTaskChannelWithoutProducer {
        channel: String,
    },
    PluginChannelWithConsumers {
        channel: String,
    },
    SchemaFloorAboveVersion {
        tasklet: String,
        floor: u32,
        version: u32,
    },
    SchemaFloorWithoutMigration {
        tasklet: String,
        floor: u32,
    },
    MaxCellsZero {
        tasklet: String,
    },
    DeclarationUnreadable {
        reason: String,
    },
    /// A setting written under a parent that does not carry it.
    UnknownField {
        declaration: String,
        fields: String,
    },
    InvalidSetting {
        declaration: String,
        setting: String,
        value: String,
        expected: String,
    },
    MultipleOutputChannels {
        tasklet: String,
    },
    BranchingChainedLoop {
        channel: String,
        leaves: usize,
    },
    ChainedLoopTerminalWithoutHandoff {
        tasklet: String,
    },
    /// A channel's JSON Schema is not an object with a `type`, or sits on a
    /// channel whose format is not `json`.
    SchemaInvalid {
        channel: String,
        reason: String,
    },
}

impl ErrorModel for TopologyIssue {
    /// The refusal in the model's one shape, the variant's fields as its
    /// details.
    fn to_error(&self) -> FlezhaError {
        self.kind().error(self.details())
    }
}

impl TopologyIssue {
    fn kind(&self) -> Code {
        match self {
            Self::DuplicateChannel(..) => Code::DuplicateChannel,
            Self::NodeIdentityCollision { .. } => Code::NodeIdentityCollision,
            Self::ChannelNameTooLong { .. } => Code::ChannelNameTooLong,
            Self::BranchTooFewArms { .. } => Code::BranchTooFewArms,
            Self::Cycle { .. } => Code::Cycle,
            Self::UnreachableTasklet { .. } => Code::UnreachableTasklet,
            Self::CellsForMissing { .. } => Code::CellsForMissing,
            Self::KeyByOnUnkeyableTarget { .. } => Code::KeyByOnUnkeyableTarget,
            Self::DuplicateKeyBy { .. } => Code::DuplicateKeyBy,
            Self::TransformAfterTerminal { .. } => Code::TransformAfterTerminal,
            Self::TransformAfterKeyBy { .. } => Code::TransformAfterKeyBy,
            Self::DanglingTransformChain { .. } => Code::DanglingTransformChain,
            Self::UnkeyedEdgeIntoDynamicTasklet { .. } => Code::UnkeyedEdgeIntoDynamicTasklet,
            Self::MailboxCapacityZero { .. } => Code::MailboxCapacityZero,
            Self::MailboxCapacityTooLarge { .. } => Code::MailboxCapacityTooLarge,
            Self::DuplicatePluginOutput { .. } => Code::DuplicatePluginOutput,
            Self::ChannelEndsTwice { .. } => Code::ChannelEndsTwice,
            Self::CallOutsidePerInputLoop { .. } => Code::CallOutsidePerInputLoop,
            Self::CallWithoutKey { .. } => Code::CallWithoutKey,
            Self::CallDeadlineZero { .. } => Code::CallDeadlineZero,
            Self::RoutedCallWithoutFactories { .. } => Code::RoutedCallWithoutFactories,
            Self::CallResponseUnread { .. } => Code::CallResponseUnread,
            Self::ChannelNamedTwice { .. } => Code::ChannelNamedTwice,
            Self::DuplicateOutputName { .. } => Code::DuplicateOutputName,
            Self::KeyedChannelWithoutPluginWire { .. } => Code::KeyedChannelWithoutPluginWire,
            Self::UnservableClock { .. } => Code::UnservableClock,
            Self::UnkeyedChannelUnderEffectivelyOnce { .. }
            | Self::DroppingPolicyUnderEffectivelyOnce { .. } => self.effectively_once_kind(),
            Self::RetryMaxZero { .. } => Code::RetryMaxZero,
            Self::CorrectionWithoutEventTime { .. } => Code::CorrectionWithoutEventTime,
            Self::CorrectionWindowZero => Code::CorrectionWindowZero,
            Self::CheckpointEveryZero => Code::CheckpointEveryZero,
            Self::MergeTooFewSources { .. } => Code::MergeTooFewSources,
            Self::DuplicateMergeSource { .. } => Code::DuplicateMergeSource,
            Self::EdgeAlreadyWired { .. } => Code::EdgeAlreadyWired,
            Self::AtCheckpointWithoutMaxDelay => Code::AtCheckpointWithoutMaxDelay,
            Self::UnknownSdkLang { .. } => Code::UnknownSdkLang,
            Self::UnusableSdkVersion { .. } => Code::UnusableSdkVersion,
            Self::NoTasklets => Code::NoTasklets,
            Self::EffectivelyOnceWithoutPersistence => Code::EffectivelyOnceWithoutPersistence,
            Self::SchemaInvalid { .. } => Code::SchemaInvalid,
            Self::CheckpointMaxDelayZero => Code::CheckpointMaxDelayZero,
            Self::ProducerOutOfRange { .. } => Code::ProducerOutOfRange,
            Self::ConsumerOutOfRange { .. } => Code::ConsumerOutOfRange,
            Self::EntryChannelWithProducer { .. } => Code::EntryChannelWithProducer,
            Self::EntryChannelWithoutConsumer { .. } => Code::EntryChannelWithoutConsumer,
            Self::InterTaskChannelWithoutProducer { .. } => Code::InterTaskChannelWithoutProducer,
            Self::PluginChannelWithConsumers { .. } => Code::PluginChannelWithConsumers,
            Self::SchemaFloorAboveVersion { .. } => Code::SchemaFloorAboveVersion,
            Self::SchemaFloorWithoutMigration { .. } => Code::SchemaFloorWithoutMigration,
            Self::MaxCellsZero { .. } => Code::MaxCellsZero,
            Self::DeclarationUnreadable { .. } => Code::DeclarationUnreadable,
            Self::UnknownField { .. } => Code::UnknownField,
            Self::InvalidSetting { .. } => Code::InvalidSetting,
            Self::MultipleOutputChannels { .. } => Code::MultipleOutputChannels,
            Self::BranchingChainedLoop { .. } => Code::BranchingChainedLoop,
            Self::ChainedLoopTerminalWithoutHandoff { .. } => {
                Code::ChainedLoopTerminalWithoutHandoff
            }
        }
    }

    fn details(&self) -> Map<String, Value> {
        let pairs: Vec<(&str, Value)> = match self {
            Self::DuplicateChannel(channel) => vec![("channel", channel.as_str().into())],
            Self::NodeIdentityCollision { name } => vec![("name", name.clone().into())],
            Self::ChannelNameTooLong { channel, len, max } => vec![
                ("channel", channel.clone().into()),
                ("len", (*len).into()),
                ("max", (*max).into()),
            ],
            Self::BranchTooFewArms { arms } => vec![("arms", (*arms).into())],
            Self::Cycle { tasklet } => vec![("tasklet", tasklet.clone().into())],
            Self::UnreachableTasklet { tasklet } => vec![("tasklet", tasklet.clone().into())],
            Self::CellsForMissing { name } => vec![("name", name.clone().into())],
            Self::KeyByOnUnkeyableTarget { channel, tasklet } => vec![
                ("channel", channel.clone().into()),
                ("tasklet", tasklet.clone().into()),
            ],
            Self::DuplicateKeyBy { channel } => vec![("channel", channel.clone().into())],
            Self::TransformAfterTerminal { channel } => vec![("channel", channel.clone().into())],
            Self::TransformAfterKeyBy { channel } => vec![("channel", channel.clone().into())],
            Self::DanglingTransformChain { channel } => vec![("channel", channel.clone().into())],
            Self::UnkeyedEdgeIntoDynamicTasklet { channel, tasklet } => vec![
                ("channel", channel.clone().into()),
                ("tasklet", tasklet.clone().into()),
            ],
            Self::MailboxCapacityZero { tasklet } => vec![("tasklet", tasklet.clone().into())],
            Self::MailboxCapacityTooLarge { tasklet, value } => vec![
                ("tasklet", tasklet.clone().into()),
                ("value", (*value).into()),
            ],
            Self::DuplicatePluginOutput { channel }
            | Self::ChannelEndsTwice { channel }
            | Self::CallOutsidePerInputLoop { channel }
            | Self::CallWithoutKey { channel }
            | Self::CallDeadlineZero { channel }
            | Self::KeyedChannelWithoutPluginWire { channel }
            | Self::UnkeyedChannelUnderEffectivelyOnce { channel }
            | Self::EntryChannelWithoutConsumer { channel }
            | Self::InterTaskChannelWithoutProducer { channel }
            | Self::PluginChannelWithConsumers { channel } => {
                vec![("channel", channel.clone().into())]
            }
            Self::RoutedCallWithoutFactories { channel, count } => vec![
                ("channel", channel.clone().into()),
                ("count", (*count).into()),
            ],
            Self::CallResponseUnread { channel, response } => vec![
                ("channel", channel.clone().into()),
                ("response", response.clone().into()),
            ],
            Self::ChannelNamedTwice {
                channel,
                named,
                output,
            } => vec![
                ("channel", channel.clone().into()),
                ("named", named.clone().into()),
                ("output", output.clone().into()),
            ],
            Self::DuplicateOutputName { channel } => vec![("channel", channel.clone().into())],
            Self::UnservableClock {
                tasklet,
                clock_type,
            } => vec![
                ("tasklet", tasklet.clone().into()),
                ("clock_type", clock_type.clone().into()),
            ],
            Self::RetryMaxZero { channel } => vec![("channel", channel.clone().into())],
            Self::DroppingPolicyUnderEffectivelyOnce { channel, policy } => vec![
                ("channel", channel.clone().into()),
                ("policy", policy.clone().into()),
            ],
            Self::CorrectionWithoutEventTime {
                tasklet,
                clock_type,
            } => vec![
                ("tasklet", tasklet.clone().into()),
                ("clock_type", clock_type.clone().into()),
            ],
            Self::MergeTooFewSources { tasklet, sources } => vec![
                ("tasklet", tasklet.clone().into()),
                ("sources", (*sources).into()),
            ],
            Self::DuplicateMergeSource { channel } => vec![("channel", channel.clone().into())],
            Self::EdgeAlreadyWired { channel, tasklet } => vec![
                ("channel", channel.clone().into()),
                ("tasklet", tasklet.clone().into()),
            ],
            Self::UnknownSdkLang { sdk_lang } => vec![("sdk_lang", (*sdk_lang).into())],
            Self::UnusableSdkVersion {
                factory_id,
                sdk_version,
            } => vec![
                ("factory_id", factory_id.clone().into()),
                ("sdk_version", sdk_version.clone().into()),
            ],
            Self::ProducerOutOfRange {
                channel,
                producer,
                tasklets,
            } => vec![
                ("channel", channel.clone().into()),
                ("producer", (*producer).into()),
                ("tasklets", (*tasklets).into()),
            ],
            Self::ConsumerOutOfRange {
                channel,
                consumer,
                tasklets,
            } => vec![
                ("channel", channel.clone().into()),
                ("consumer", (*consumer).into()),
                ("tasklets", (*tasklets).into()),
            ],
            Self::EntryChannelWithProducer { channel } => vec![("channel", channel.clone().into())],
            Self::SchemaFloorAboveVersion { .. } | Self::SchemaFloorWithoutMigration { .. } => {
                self.floor_details()
            }
            Self::MaxCellsZero { tasklet } => vec![("tasklet", tasklet.clone().into())],
            Self::DeclarationUnreadable { reason } => vec![("reason", reason.clone().into())],
            Self::UnknownField {
                declaration,
                fields,
            } => vec![
                ("declaration", declaration.clone().into()),
                ("fields", fields.clone().into()),
            ],
            Self::InvalidSetting {
                declaration,
                setting,
                value,
                expected,
            } => vec![
                ("declaration", declaration.clone().into()),
                ("setting", setting.clone().into()),
                ("value", value.clone().into()),
                ("expected", expected.clone().into()),
            ],
            Self::MultipleOutputChannels { tasklet } => vec![("tasklet", tasklet.clone().into())],
            Self::BranchingChainedLoop { channel, leaves } => vec![
                ("channel", channel.clone().into()),
                ("leaves", (*leaves).into()),
            ],
            Self::ChainedLoopTerminalWithoutHandoff { tasklet } => {
                vec![("tasklet", tasklet.clone().into())]
            }
            Self::SchemaInvalid { channel, reason } => vec![
                ("channel", channel.clone().into()),
                ("reason", reason.clone().into()),
            ],
            Self::CorrectionWindowZero
            | Self::CheckpointEveryZero
            | Self::AtCheckpointWithoutMaxDelay
            | Self::NoTasklets
            | Self::EffectivelyOnceWithoutPersistence
            | Self::CheckpointMaxDelayZero => Vec::new(),
        };
        pairs
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect()
    }

    /// A schema floor's tasklet and floor, and the version a floor above it passed.
    fn floor_details(&self) -> Vec<(&'static str, Value)> {
        match self {
            Self::SchemaFloorAboveVersion {
                tasklet,
                floor,
                version,
            } => vec![
                ("tasklet", tasklet.clone().into()),
                ("floor", (*floor).into()),
                ("version", (*version).into()),
            ],
            Self::SchemaFloorWithoutMigration { tasklet, floor } => {
                vec![
                    ("tasklet", tasklet.clone().into()),
                    ("floor", (*floor).into()),
                ]
            }
            _ => Vec::new(),
        }
    }

    /// The code of a rule effectively-once delivery sets on a channel.
    fn effectively_once_kind(&self) -> Code {
        match self {
            Self::UnkeyedChannelUnderEffectivelyOnce { .. } => {
                Code::UnkeyedChannelUnderEffectivelyOnce
            }
            _ => Code::DroppingPolicyUnderEffectivelyOnce,
        }
    }
}

flz_transport::model_error!(TopologyIssue);

/// A verdict as one error: the first issue's code, message and details, with
/// `details.issues` listing every issue as `{code, message, details}`, so a
/// reader learns every refusal that fired without parsing prose.
pub fn render_issues(issues: &[TopologyIssue]) -> FlezhaError {
    let listed: Vec<Value> = issues
        .iter()
        .map(|issue| {
            let error = issue.to_error();
            serde_json::json!({
                "code": error.code,
                "message": error.message,
                "details": error.details,
            })
        })
        .collect();
    let mut error = match issues.first() {
        Some(first) => first.to_error(),
        // `check` refuses only with at least one issue.
        None => FlezhaError::with(
            flz_transport::errors::UNCATALOGUED,
            [("reason", "an empty topology verdict".into())],
        ),
    };
    error
        .details
        .insert("issues".to_string(), Value::Array(listed));
    error
}
