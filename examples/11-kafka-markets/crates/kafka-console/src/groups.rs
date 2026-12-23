//! Consumer groups for the console (DESIGN §5, K.2b; offset resets K.3a): the `ex11-common` admin
//! calls on a blocking thread, limited to the example's groups (`ex11.*` and the one of
//! ClickHouse's Kafka engine). The broker filters by the BFF's ACLs; the BFF filters too.

use anyhow::{Result, bail};
use ex11_common::groups::{self, Committed, GroupDescription, GroupListing};
use ex11_common::topics::is_own_group;

use crate::kafka::Kafka;

impl Kafka {
    pub async fn list_groups(&self) -> Result<Vec<GroupListing>> {
        let admin = self.admin.clone();
        let mut all = tokio::task::spawn_blocking(move || groups::list(admin.inner())).await??;
        all.retain(|g| is_own_group(&g.id));
        Ok(all)
    }

    pub async fn describe_groups(&self, mut ids: Vec<String>) -> Result<Vec<GroupDescription>> {
        ids.retain(|id| is_own_group(id));
        let admin = self.admin.clone();
        tokio::task::spawn_blocking(move || groups::describe(admin.inner(), &ids)).await?
    }

    pub async fn committed(&self, group: &str) -> Result<Vec<Committed>> {
        if !is_own_group(group) {
            bail!("not an ex11 group: {group}");
        }
        let (admin, group) = (self.admin.clone(), group.to_owned());
        tokio::task::spawn_blocking(move || groups::committed(admin.inner(), &group)).await?
    }

    /// Commit `(topic, partition, offset)`s for an `ex11.*` group (offset resets, K.3a).
    pub async fn alter_offsets(
        &self,
        group: &str,
        offsets: Vec<(String, i32, i64)>,
    ) -> Result<Vec<Committed>> {
        if !is_own_group(group) {
            bail!("not an ex11 group: {group}");
        }
        let (admin, group) = (self.admin.clone(), group.to_owned());
        tokio::task::spawn_blocking(move || groups::alter_offsets(admin.inner(), &group, &offsets))
            .await?
    }
}
