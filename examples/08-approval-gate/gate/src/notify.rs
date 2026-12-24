//! The notification: a fixed text, the request's id, and a link to sign in and decide. It has
//! none of the agent's words, no secret, and nothing that approves by itself (ntfy can attach
//! buttons that send HTTP requests; this never does).

use anyhow::{Context, Result, ensure};

pub struct Ntfy {
    /// `http://ntfy.<namespace>.svc.cluster.local:8080/<topic>`
    pub topic_url: String,
    pub user: String,
    pub password: String,
}

pub struct Message {
    pub title: &'static str,
    pub body: String,
    pub link: String,
}

/// `ui` is the Argo Workflows UI, with its base path.
pub fn message(ui: &str, namespace: &str, id: &str, answer_within: &str) -> Message {
    let link = format!("{}/workflows/{namespace}/{id}", ui.trim_end_matches('/'));
    Message {
        title: "An agent asks for approval",
        body: format!(
            "Request {id} waits for your decision. Without an answer within {answer_within} it \
             counts as rejected. Sign in, click the step \"approval\" and its RESUME button, \
             and choose approve or reject in the dropdown: {link}"
        ),
        link,
    }
}

pub async fn send(ntfy: &Ntfy, message: &Message) -> Result<()> {
    let response = crate::cluster::client()
        .build()?
        .post(&ntfy.topic_url)
        .basic_auth(&ntfy.user, Some(&ntfy.password))
        .header("Title", message.title)
        .header("Click", &message.link)
        .body(message.body.clone())
        .send()
        .await
        .context("reach ntfy")?;
    ensure!(
        response.status().is_success(),
        "ntfy answered {}",
        response.status()
    );
    Ok(())
}
