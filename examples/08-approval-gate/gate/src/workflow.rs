//! The one Workflow this example submits, and what a Workflow says about its approval.

use serde_json::{Value, json};

use crate::request::Notice;

/// The WorkflowTemplate (manifests/gate/workflow-template.yaml). No caller chooses it.
pub const TEMPLATE: &str = "publish-notice";
/// Who asked: the verified `sub` of the agent's token.
pub const REQUESTED_BY: &str = "examples.platform.archistrate.dev/requested-by";

/// Its suspend and publish steps, by the name of their template.
const APPROVAL: &str = "approval";
const PUBLISH: &str = "publish";
/// Its parameter, which is the label of the field in the UI.
const DECISION: &str = "approve-or-reject";

// argo-server writes these from the verified login of whoever acted last.
const ACTOR_ID: &str = "/metadata/labels/workflows.argoproj.io~1actor";
const ACTOR_NAME: &str = "/metadata/labels/workflows.argoproj.io~1actor-preferred-username";
const ACTION: &str = "/metadata/labels/workflows.argoproj.io~1action";

/// The template's name and the two parameters. The admission policy refuses anything more.
pub fn submission(notice: &Notice, requested_by: &str) -> Value {
    json!({
        "apiVersion": "argoproj.io/v1alpha1",
        "kind": "Workflow",
        "metadata": {
            "name": notice.id(),
            "annotations": {REQUESTED_BY: requested_by},
        },
        "spec": {
            "workflowTemplateRef": {"name": TEMPLATE},
            "arguments": {"parameters": [
                {"name": "title", "value": notice.title()},
                {"name": "text", "value": notice.text()},
            ]},
        },
    })
}

/// The request a Workflow carries, if its name is the id of that request.
pub fn requested_notice(workflow: &Value) -> Result<Notice, String> {
    let parameter = |name: &str| {
        workflow
            .pointer("/spec/arguments/parameters")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .find(|p| p["name"] == name)
            .and_then(|p| p["value"].as_str())
            .ok_or_else(|| format!("the workflow has no parameter {name}"))
    };
    let notice = Notice::new(parameter("title")?, parameter("text")?)?;
    if workflow["metadata"]["name"] != notice.id().as_str() {
        return Err("the workflow's name is not the id of its request".into());
    }
    Ok(notice)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Approval {
    pub approver: String,
    pub approver_id: String,
    pub at: String,
}

/// The approval, or why there is none. It takes both: the decision on the suspend node, and
/// the labels that argo-server writes when a signed-in person resumes. The decision alone
/// proves nothing, because a pod of the workflow can report outputs for any node.
pub fn approval(workflow: &Value) -> Result<Approval, String> {
    let node = node(workflow, APPROVAL).ok_or("the workflow has no approval step")?;
    if node["type"] != "Suspend" || node["phase"] != "Succeeded" {
        return Err("the approval step is not finished".into());
    }
    match decision(node) {
        Some("approve") => {}
        other => return Err(format!("the decision is {}", other.unwrap_or("missing"))),
    }
    let label = |pointer| {
        workflow
            .pointer(pointer)
            .and_then(Value::as_str)
            .unwrap_or_default()
    };
    if label(ACTION) != "Resume" || label(ACTOR_NAME).is_empty() || label(ACTOR_ID).is_empty() {
        return Err("no signed-in person resumed the workflow".into());
    }
    Ok(Approval {
        approver: label(ACTOR_NAME).to_owned(),
        approver_id: label(ACTOR_ID).to_owned(),
        at: node["finishedAt"].as_str().unwrap_or_default().to_owned(),
    })
}

/// Where a request stands, for the agent. It doesn't name the approver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Waiting,
    Rejected,
    NoAnswer,
    Publishing,
    Published,
    Failed,
}

pub fn state(workflow: &Value) -> State {
    // "Stop" and "Terminate" in the UI.
    if workflow
        .pointer("/spec/shutdown")
        .is_some_and(|s| !s.is_null())
    {
        return State::Rejected;
    }
    let phase = workflow.pointer("/status/phase").and_then(Value::as_str);
    let ended = matches!(phase, Some("Succeeded" | "Failed" | "Error"));
    let approval =
        node(workflow, APPROVAL).map(|n| (n["phase"].as_str().unwrap_or_default(), decision(n)));
    match approval {
        None | Some(("Pending" | "Running", _)) if !ended => State::Waiting,
        Some(("Succeeded", Some("approve"))) => {
            let published = node(workflow, PUBLISH).is_some_and(|n| n["phase"] == "Succeeded");
            match (published, ended) {
                (true, _) => State::Published,
                (false, false) => State::Publishing,
                (false, true) => State::Failed,
            }
        }
        Some(("Succeeded", Some("reject"))) => State::Rejected,
        // `choose`: a person sent the form without choosing.
        Some(("Succeeded", Some("no-answer" | "choose"))) => State::NoAnswer,
        _ => State::Failed,
    }
}

fn node<'a>(workflow: &'a Value, template: &str) -> Option<&'a Value> {
    workflow
        .pointer("/status/nodes")?
        .as_object()?
        .values()
        .find(|n| n["templateName"] == template)
}

fn decision(node: &Value) -> Option<&str> {
    node.pointer("/outputs/parameters")?
        .as_array()?
        .iter()
        .find(|p| p["name"] == DECISION)?["value"]
        .as_str()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workflow(decision: &str) -> Value {
        let notice = Notice::new("Maintenance", "Tonight").unwrap();
        let mut wf = submission(&notice, "actor/a/b");
        wf["metadata"]["labels"] = json!({
            "workflows.argoproj.io/action": "Resume",
            "workflows.argoproj.io/actor": "0b1c",
            "workflows.argoproj.io/actor-preferred-username": "erin",
        });
        wf["status"] = json!({"phase": "Running", "nodes": {"n1": {
            "type": "Suspend", "templateName": "approval", "phase": "Succeeded",
            "finishedAt": "2026-12-24T10:00:00Z",
            "outputs": {"parameters": [{"name": DECISION, "value": decision}]},
        }}});
        wf
    }

    #[test]
    fn an_approval_needs_the_decision_and_a_signed_in_person() {
        let approved = approval(&workflow("approve")).unwrap();
        assert_eq!(
            (approved.approver.as_str(), approved.approver_id.as_str()),
            ("erin", "0b1c")
        );

        for other in ["reject", "no-answer", "choose", "APPROVE", ""] {
            assert!(approval(&workflow(other)).is_err(), "{other}");
        }
        // Forged outputs, a stopped workflow, or a Kubernetes token without a user name.
        for (label, value) in [
            ("workflows.argoproj.io/action", json!(null)),
            ("workflows.argoproj.io/action", json!("Stop")),
            ("workflows.argoproj.io/actor", json!(null)),
            ("workflows.argoproj.io/actor-preferred-username", json!("")),
        ] {
            let mut wf = workflow("approve");
            wf["metadata"]["labels"][label] = value;
            assert!(approval(&wf).is_err(), "{label}");
        }
        let mut open = workflow("approve");
        open["status"]["nodes"]["n1"]["phase"] = json!("Running");
        assert!(approval(&open).is_err());
        assert!(approval(&json!({})).is_err());
    }

    #[test]
    fn a_workflow_whose_name_is_not_the_id_of_its_request_is_refused() {
        let mut wf = workflow("approve");
        assert!(requested_notice(&wf).is_ok());
        wf["spec"]["arguments"]["parameters"][1]["value"] = json!("Another text");
        assert!(requested_notice(&wf).is_err());
    }

    #[test]
    fn the_state_of_a_request() {
        let new = submission(&Notice::new("a", "b").unwrap(), "x");
        assert_eq!(state(&new), State::Waiting);
        assert_eq!(state(&workflow("reject")), State::Rejected);
        assert_eq!(state(&workflow("no-answer")), State::NoAnswer);
        assert_eq!(state(&workflow("choose")), State::NoAnswer);
        assert_eq!(state(&workflow("approve")), State::Publishing);

        let mut published = workflow("approve");
        published["status"]["nodes"]["n2"] =
            json!({"type": "Pod", "templateName": "publish", "phase": "Succeeded"});
        assert_eq!(state(&published), State::Published);

        let mut failed = workflow("approve");
        failed["status"]["phase"] = json!("Failed");
        assert_eq!(state(&failed), State::Failed);

        let mut stopped = workflow("no-answer");
        stopped["spec"]["shutdown"] = json!("Stop");
        assert_eq!(state(&stopped), State::Rejected);

        let invalid = json!({"status": {"phase": "Error"}});
        assert_eq!(state(&invalid), State::Failed);
    }
}
