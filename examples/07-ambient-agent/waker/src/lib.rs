//! The waker of example 07-ambient-agent.
//!
//! An Argo Events Sensor posts every event here. The waker calls one agent with it, as
//! its own Keycloak client, through agentgateway. It holds no state it depends on:
//!
//! * **Duplicates.** The A2A message id is derived from the CloudEvent's source and id
//!   ([`event::Alert::message_id`]). kagent runs an agent once per caller, agent and
//!   message id, and answers a repeat with the first run's task.
//! * **The schedule.** A tick is an alert whose id is the slot it stands for, so a slot
//!   that ticks twice is a duplicate like any other ([`event::Record::from_argo`]).
//! * **Failures.** [`agent::Outcome`] says whether trying again can help. If it can, the
//!   Sensor retries (same message id, so never a second run) and dead-letters the event
//!   when its retries are used up. If it can't, the waker dead-letters it at once.

pub mod agent;
pub mod dlq;
pub mod event;
pub mod kafka;
pub mod server;
pub mod token;
