//! The gated action: publish the notice as one ConfigMap. It runs after the approval step,
//! and checks the approval again itself.

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};

use crate::cluster::{Cluster, Created};
use crate::workflow::{self, REQUESTED_BY};

#[derive(Debug, PartialEq, Eq)]
pub enum Published {
    Now,
    /// By an earlier try of this step, or by an earlier workflow with the same request.
    Before,
}

pub async fn publish(cluster: &Cluster, workflow_name: &str) -> Result<Published> {
    let wf = cluster
        .workflow(workflow_name)
        .await
        .context("read the workflow")?;
    let notice = workflow::requested_notice(&wf).map_err(|e| anyhow!(e))?;
    let approval = workflow::approval(&wf).map_err(|e| anyhow!("not approved: {e}"))?;
    let requested_by = wf["metadata"]["annotations"][REQUESTED_BY]
        .as_str()
        .unwrap_or("unknown");

    // The name makes it happen once: the API server refuses a second object with it.
    let config_map = json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": notice.id(),
            "labels": {
                "examples.platform.archistrate.dev/name": "08-approval-gate",
                "app.kubernetes.io/component": "notice",
            },
        },
        "immutable": true,
        "data": {
            "title": notice.title(),
            "text": notice.text(),
            "requested-by": requested_by,
            "approved-by": approval.approver,
            "approved-by-id": approval.approver_id,
            "approved-at": approval.at,
            "workflow-uid": wf["metadata"]["uid"].as_str().unwrap_or_default(),
        },
    });
    let outcome = match cluster
        .create_config_map(&config_map)
        .await
        .context("create the notice")?
    {
        Created::New => Published::Now,
        Created::Exists(existing) => {
            let same = |key: &str, value: &str| {
                existing
                    .pointer(&format!("/data/{key}"))
                    .and_then(Value::as_str)
                    == Some(value)
            };
            if !same("title", notice.title()) || !same("text", notice.text()) {
                return Err(anyhow!("another object has the notice's name"));
            }
            Published::Before
        }
    };
    tracing::info!(
        id = notice.id(),
        approver = approval.approver,
        ?outcome,
        "publish"
    );
    Ok(outcome)
}
