//! Consumer groups through librdkafka's admin API (the console, DESIGN §5, and
//! `ex11-lab list`/`cleanup`).
//!
//! rust-rdkafka 0.40 wraps none of ListConsumerGroups, DescribeConsumerGroups,
//! ListConsumerGroupOffsets or AlterConsumerGroupOffsets. Its classic
//! `fetch_group_list` (ListGroups + DescribeGroups) can't describe groups on the
//! new consumer protocol (KIP-848), so these call librdkafka's C API directly. DescribeConsumerGroups picks
//! ConsumerGroupDescribe or DescribeGroups per group type, and reports the type.
//!
//! Each call blocks: a private result queue, one admin request, one event. The
//! broker filters every answer by the caller's ACLs (`Describe` on the groups).

use std::ffi::{CStr, CString, c_char};
use std::ptr;
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use rdkafka::ClientContext;
use rdkafka::bindings as rd;
use rdkafka::client::Client;
use serde::Serialize;

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Serialize)]
pub struct GroupListing {
    pub id: String,
    pub state: String,
    /// `classic` or `consumer` (KIP-848).
    pub protocol: String,
    pub simple: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct TopicPartition {
    pub topic: String,
    pub partition: i32,
}

#[derive(Debug, Clone, Serialize)]
pub struct Member {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub host: String,
    pub assignment: Vec<TopicPartition>,
    /// The coordinator's target assignment (consumer protocol only): differs from
    /// `assignment` while a member is still revoking or adopting partitions.
    pub target_assignment: Option<Vec<TopicPartition>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GroupDescription {
    pub id: String,
    pub error: Option<String>,
    pub state: String,
    pub protocol: String,
    pub simple: bool,
    pub assignor: String,
    pub coordinator: Option<i32>,
    pub members: Vec<Member>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Committed {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub error: Option<String>,
}

// ---------------------------------------------------------------- RAII

struct Queue(*mut rd::rd_kafka_queue_t);
impl Drop for Queue {
    fn drop(&mut self) {
        unsafe { rd::rd_kafka_queue_destroy(self.0) }
    }
}

struct Options(*mut rd::rd_kafka_AdminOptions_t);
impl Drop for Options {
    fn drop(&mut self) {
        unsafe { rd::rd_kafka_AdminOptions_destroy(self.0) }
    }
}

struct Event(*mut rd::rd_kafka_event_t);
impl Drop for Event {
    fn drop(&mut self) {
        unsafe { rd::rd_kafka_event_destroy(self.0) }
    }
}

/// A C string owned by librdkafka, copied (empty for NULL).
unsafe fn string(p: *const c_char) -> String {
    if p.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
    }
}

unsafe fn error_text(e: *const rd::rd_kafka_error_t) -> Option<String> {
    (!e.is_null()).then(|| unsafe { string(rd::rd_kafka_error_string(e)) })
}

unsafe fn partitions(list: *const rd::rd_kafka_topic_partition_list_t) -> Vec<TopicPartition> {
    let mut out: Vec<TopicPartition> = unsafe { elems(list) }
        .iter()
        .map(|e| TopicPartition {
            topic: unsafe { string(e.topic) },
            partition: e.partition,
        })
        .collect();
    out.sort();
    out
}

unsafe fn elems<'a>(
    list: *const rd::rd_kafka_topic_partition_list_t,
) -> &'a [rd::rd_kafka_topic_partition_t] {
    if list.is_null() {
        return &[];
    }
    let l = unsafe { &*list };
    if l.cnt <= 0 || l.elems.is_null() {
        return &[];
    }
    unsafe { std::slice::from_raw_parts(l.elems, l.cnt as usize) }
}

fn state_name(s: rd::rd_kafka_consumer_group_state_t) -> String {
    unsafe { string(rd::rd_kafka_consumer_group_state_name(s)) }
}

fn type_name(t: rd::rd_kafka_consumer_group_type_t) -> String {
    match t {
        rd::rd_kafka_consumer_group_type_t::RD_KAFKA_CONSUMER_GROUP_TYPE_CONSUMER => {
            "consumer".into()
        }
        rd::rd_kafka_consumer_group_type_t::RD_KAFKA_CONSUMER_GROUP_TYPE_CLASSIC => {
            "classic".into()
        }
        _ => "unknown".into(),
    }
}

/// Issue one admin request with `issue(rk, options, queue)` and wait for its event.
fn request(
    rk: *mut rd::rd_kafka_t,
    op: rd::rd_kafka_admin_op_t,
    issue: impl FnOnce(
        *mut rd::rd_kafka_t,
        *const rd::rd_kafka_AdminOptions_t,
        *mut rd::rd_kafka_queue_t,
    ),
) -> Result<Event> {
    let queue = Queue(unsafe { rd::rd_kafka_queue_new(rk) });
    let opts = Options(unsafe { rd::rd_kafka_AdminOptions_new(rk, op) });
    if queue.0.is_null() || opts.0.is_null() {
        bail!("librdkafka: cannot allocate an admin request");
    }
    let mut errstr = [0 as c_char; 256];
    let err = unsafe {
        rd::rd_kafka_AdminOptions_set_request_timeout(
            opts.0,
            TIMEOUT.as_millis() as i32,
            errstr.as_mut_ptr(),
            errstr.len(),
        )
    };
    if err != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
        bail!("request timeout: {}", unsafe { string(errstr.as_ptr()) });
    }
    issue(rk, opts.0, queue.0);
    let ev = unsafe {
        rd::rd_kafka_queue_poll(
            queue.0,
            (TIMEOUT + Duration::from_secs(5)).as_millis() as i32,
        )
    };
    if ev.is_null() {
        bail!("no answer within {}s", TIMEOUT.as_secs() + 5);
    }
    let ev = Event(ev);
    if unsafe { rd::rd_kafka_event_error(ev.0) }
        != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR
    {
        bail!("{}", unsafe {
            string(rd::rd_kafka_event_error_string(ev.0))
        });
    }
    Ok(ev)
}

/// Every group the coordinators know (ListGroups on every broker), any protocol.
pub fn list<C: ClientContext>(client: &Client<C>) -> Result<Vec<GroupListing>> {
    let ev = request(
        client.native_ptr(),
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS,
        |rk, o, q| unsafe { rd::rd_kafka_ListConsumerGroups(rk, o, q) },
    )?;
    let res = unsafe { rd::rd_kafka_event_ListConsumerGroups_result(ev.0) };
    if res.is_null() {
        bail!("ListConsumerGroups: unexpected event");
    }
    let mut n = 0usize;
    let errs = unsafe { rd::rd_kafka_ListConsumerGroups_result_errors(res, &mut n) };
    for i in 0..n {
        // A broker that didn't answer: the list may be partial.
        let e = unsafe { *errs.add(i) };
        tracing::warn!(error = unsafe { error_text(e) }, "ListConsumerGroups");
    }
    let valid = unsafe { rd::rd_kafka_ListConsumerGroups_result_valid(res, &mut n) };
    let mut out: Vec<GroupListing> = (0..n)
        .map(|i| unsafe {
            let g = *valid.add(i);
            GroupListing {
                id: string(rd::rd_kafka_ConsumerGroupListing_group_id(g)),
                state: state_name(rd::rd_kafka_ConsumerGroupListing_state(g)),
                protocol: type_name(rd::rd_kafka_ConsumerGroupListing_type(g)),
                simple: rd::rd_kafka_ConsumerGroupListing_is_simple_consumer_group(g) != 0,
            }
        })
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}

/// Members, assignments, state, protocol and assignor of `ids`.
pub fn describe<C: ClientContext>(
    client: &Client<C>,
    ids: &[String],
) -> Result<Vec<GroupDescription>> {
    if ids.is_empty() {
        return Ok(vec![]);
    }
    let ids: Vec<CString> = ids
        .iter()
        .map(|id| CString::new(id.as_str()))
        .collect::<Result<_, _>>()?;
    let mut ptrs: Vec<*const c_char> = ids.iter().map(|s| s.as_ptr()).collect();
    let ev = request(
        client.native_ptr(),
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS,
        |rk, o, q| unsafe {
            rd::rd_kafka_DescribeConsumerGroups(rk, ptrs.as_mut_ptr(), ptrs.len(), o, q)
        },
    )?;
    let res = unsafe { rd::rd_kafka_event_DescribeConsumerGroups_result(ev.0) };
    if res.is_null() {
        bail!("DescribeConsumerGroups: unexpected event");
    }
    let mut n = 0usize;
    let groups = unsafe { rd::rd_kafka_DescribeConsumerGroups_result_groups(res, &mut n) };
    Ok((0..n)
        .map(|i| unsafe { describe_one(*groups.add(i)) })
        .collect())
}

/// The committed offsets of `group` (OffsetFetch for all its partitions).
pub fn committed<C: ClientContext>(client: &Client<C>, group: &str) -> Result<Vec<Committed>> {
    let id = CString::new(group)?;
    let mut req = unsafe { rd::rd_kafka_ListConsumerGroupOffsets_new(id.as_ptr(), ptr::null()) };
    if req.is_null() {
        bail!("librdkafka: cannot allocate ListConsumerGroupOffsets");
    }
    let result = request(
        client.native_ptr(),
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS,
        |rk, o, q| unsafe { rd::rd_kafka_ListConsumerGroupOffsets(rk, &mut req, 1, o, q) },
    );
    // librdkafka copies the request; the caller frees it.
    unsafe { rd::rd_kafka_ListConsumerGroupOffsets_destroy(req) };
    let ev = result?;
    let res = unsafe { rd::rd_kafka_event_ListConsumerGroupOffsets_result(ev.0) };
    if res.is_null() {
        bail!("ListConsumerGroupOffsets: unexpected event");
    }
    let mut n = 0usize;
    let groups = unsafe { rd::rd_kafka_ListConsumerGroupOffsets_result_groups(res, &mut n) };
    let Some(g) = (0..n).map(|i| unsafe { *groups.add(i) }).next() else {
        return Ok(vec![]);
    };
    if let Some(e) = unsafe { error_text(rd::rd_kafka_group_result_error(g)) } {
        return Err(anyhow!("OffsetFetch {group}: {e}"));
    }
    let mut out: Vec<Committed> = unsafe { elems(rd::rd_kafka_group_result_partitions(g)) }
        .iter()
        .map(|e| Committed {
            topic: unsafe { string(e.topic) },
            partition: e.partition,
            offset: e.offset,
            error: (e.err != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR)
                .then(|| unsafe { string(rd::rd_kafka_err2str(e.err)) }),
        })
        .collect();
    out.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
    Ok(out)
}

/// Commit `offsets` (topic, partition, offset) for `group` (OffsetCommit through
/// AlterConsumerGroupOffsets). The broker refuses it while the group has members
/// (UNKNOWN_MEMBER_ID); the console checks that the group is empty first. Returns
/// each partition's result.
pub fn alter_offsets<C: ClientContext>(
    client: &Client<C>,
    group: &str,
    offsets: &[(String, i32, i64)],
) -> Result<Vec<Committed>> {
    if offsets.is_empty() {
        return Ok(vec![]);
    }
    let id = CString::new(group)?;
    let mut tpl = rdkafka::TopicPartitionList::new();
    for (topic, partition, offset) in offsets {
        tpl.add_partition_offset(topic, *partition, rdkafka::Offset::Offset(*offset))?;
    }
    let mut req = unsafe { rd::rd_kafka_AlterConsumerGroupOffsets_new(id.as_ptr(), tpl.ptr()) };
    if req.is_null() {
        bail!("librdkafka: cannot allocate AlterConsumerGroupOffsets");
    }
    let result = request(
        client.native_ptr(),
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_ALTERCONSUMERGROUPOFFSETS,
        |rk, o, q| unsafe { rd::rd_kafka_AlterConsumerGroupOffsets(rk, &mut req, 1, o, q) },
    );
    unsafe { rd::rd_kafka_AlterConsumerGroupOffsets_destroy(req) };
    let ev = result?;
    let res = unsafe { rd::rd_kafka_event_AlterConsumerGroupOffsets_result(ev.0) };
    if res.is_null() {
        bail!("AlterConsumerGroupOffsets: unexpected event");
    }
    let mut n = 0usize;
    let groups = unsafe { rd::rd_kafka_AlterConsumerGroupOffsets_result_groups(res, &mut n) };
    let Some(g) = (0..n).map(|i| unsafe { *groups.add(i) }).next() else {
        bail!("AlterConsumerGroupOffsets {group}: no result");
    };
    if let Some(e) = unsafe { error_text(rd::rd_kafka_group_result_error(g)) } {
        return Err(anyhow!("OffsetCommit {group}: {e}"));
    }
    let mut out: Vec<Committed> = unsafe { elems(rd::rd_kafka_group_result_partitions(g)) }
        .iter()
        .map(|e| Committed {
            topic: unsafe { string(e.topic) },
            partition: e.partition,
            offset: e.offset,
            error: (e.err != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR)
                .then(|| unsafe { string(rd::rd_kafka_err2str(e.err)) }),
        })
        .collect();
    out.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
    Ok(out)
}

unsafe fn describe_one(g: *const rd::rd_kafka_ConsumerGroupDescription_t) -> GroupDescription {
    unsafe {
        let coordinator = rd::rd_kafka_ConsumerGroupDescription_coordinator(g);
        let members = (0..rd::rd_kafka_ConsumerGroupDescription_member_count(g))
            .map(|i| {
                let m = rd::rd_kafka_ConsumerGroupDescription_member(g, i);
                let instance = string(rd::rd_kafka_MemberDescription_group_instance_id(m));
                let target = rd::rd_kafka_MemberDescription_target_assignment(m);
                Member {
                    member_id: string(rd::rd_kafka_MemberDescription_consumer_id(m)),
                    group_instance_id: (!instance.is_empty()).then_some(instance),
                    client_id: string(rd::rd_kafka_MemberDescription_client_id(m)),
                    host: string(rd::rd_kafka_MemberDescription_host(m)),
                    assignment: partitions(rd::rd_kafka_MemberAssignment_partitions(
                        rd::rd_kafka_MemberDescription_assignment(m),
                    )),
                    target_assignment: (!target.is_null())
                        .then(|| partitions(rd::rd_kafka_MemberAssignment_partitions(target))),
                }
            })
            .collect();
        GroupDescription {
            id: string(rd::rd_kafka_ConsumerGroupDescription_group_id(g)),
            error: error_text(rd::rd_kafka_ConsumerGroupDescription_error(g)),
            state: state_name(rd::rd_kafka_ConsumerGroupDescription_state(g)),
            protocol: type_name(rd::rd_kafka_ConsumerGroupDescription_type(g)),
            simple: rd::rd_kafka_ConsumerGroupDescription_is_simple_consumer_group(g) != 0,
            assignor: string(rd::rd_kafka_ConsumerGroupDescription_partition_assignor(g)),
            coordinator: (!coordinator.is_null()).then(|| rd::rd_kafka_Node_id(coordinator)),
            members,
        }
    }
}
