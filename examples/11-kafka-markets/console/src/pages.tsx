import { useState } from "react";
import { AclTable } from "./acls.tsx";
import { CreateTopic, TopicAdmin } from "./admin.tsx";
import type { BrokerDetail, ClusterView, PartitionDetail, TopicDetail, TopicSummary } from "./api.ts";
import { Badge, Configs, Status } from "./components.tsx";
import { bytes, duration, num, retentionBytes } from "./format.ts";
import { useApi } from "./hooks.ts";
import { href, hrefQuery } from "./router.ts";

const REFRESH_MS = 5000;

function NoMetrics({ metrics }: { metrics: boolean }) {
  return metrics ? null : (
    <p className="muted">Prometheus is not configured: sizes, rates and the quorum are not shown.</p>
  );
}

export function Overview() {
  const state = useApi<ClusterView>("/cluster", REFRESH_MS);
  return (
    <Status state={state}>
      {(c) => (
        <>
          <h1>Cluster</h1>
          <NoMetrics metrics={c.metrics} />
          <dl className="facts">
            <dt>Cluster id</dt>
            <dd className="mono">{c.cluster_id ?? "–"}</dd>
            <dt>Kafka</dt>
            <dd>
              {c.kafka?.version ?? "–"} (metadata {c.kafka?.metadata_version ?? "–"})
            </dd>
            <dt>Strimzi</dt>
            <dd>{c.kafka?.operator_last_successful_version ?? "–"}</dd>
            <dt>Ready</dt>
            <dd>
              {(c.kafka?.conditions ?? []).map((k) => (
                <Badge key={k.type} kind={k.status === "True" ? "ok" : "warn"}>
                  {k.type}={k.status}
                </Badge>
              ))}
            </dd>
            <dt>Active controller</dt>
            <dd>
              {c.active_controller ?? "–"}{" "}
              <span className="muted">
                (the KRaft quorum leader; metadata names broker {c.controller_id ?? "–"}, a random live broker
                under KRaft, which forwards admin requests to the active controller)
              </span>
            </dd>
            <dt>ex11 topics</dt>
            <dd>
              <a href={href("topics")}>{c.topics}</a>
            </dd>
          </dl>

          <h2>Brokers</h2>
          <table>
            <thead>
              <tr>
                <th>Id</th>
                <th>Address</th>
                <th>Leaders</th>
                <th>Partitions</th>
                <th>Under-replicated</th>
              </tr>
            </thead>
            <tbody>
              {c.brokers.map((b) => (
                <tr key={b.id}>
                  <td>
                    <a href={href("brokers", b.id)}>{b.id}</a> {b.controller && <Badge kind="info">active controller</Badge>}
                  </td>
                  <td className="mono">
                    {b.host}:{b.port}
                  </td>
                  <td>{num(b.leaders)}</td>
                  <td>{num(b.partitions)}</td>
                  <td>
                    {b.under_replicated ? <Badge kind="bad">{b.under_replicated}</Badge> : num(b.under_replicated)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>

          <h2>KRaft quorum</h2>
          <p className="muted">
            Every node is a combined controller + broker. A node's view of the metadata log: its state, the leader it
            follows, the epoch, and how far its log is behind the high watermark.
          </p>
          <table>
            <thead>
              <tr>
                <th>Node</th>
                <th>State</th>
                <th>Leader</th>
                <th>Epoch</th>
                <th>High watermark</th>
                <th>Log end</th>
                <th>Lag</th>
              </tr>
            </thead>
            <tbody>
              {c.quorum.map((q) => (
                <tr key={q.node}>
                  <td>{q.node}</td>
                  <td>{q.state ?? "–"}</td>
                  <td>{num(q.leader)}</td>
                  <td>{num(q.epoch)}</td>
                  <td>{num(q.high_watermark)}</td>
                  <td>{num(q.log_end_offset)}</td>
                  <td>
                    {q.high_watermark !== null && q.log_end_offset !== null
                      ? num(Math.max(0, q.high_watermark - q.log_end_offset))
                      : "–"}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>

          <h2>Node pools</h2>
          <ul>
            {c.node_pools.map((p) => (
              <li key={p.name}>
                <span className="mono">{p.name}</span>: {(p.roles ?? []).join(" + ")}, nodes{" "}
                {(p.node_ids ?? []).join(", ")}
              </li>
            ))}
          </ul>
        </>
      )}
    </Status>
  );
}

export function Broker({ id }: { id: string }) {
  const state = useApi<BrokerDetail>(`/brokers/${encodeURIComponent(id)}`);
  const [filter, setFilter] = useState("");
  return (
    <Status state={state}>
      {(b) => (
        <>
          <p className="crumbs">
            <a href={href()}>Cluster</a> / broker {b.broker.id}
          </p>
          <h1>
            Broker {b.broker.id} {b.controller && <Badge kind="info">active controller</Badge>}
          </h1>
          <p className="mono">
            {b.broker.host}:{b.broker.port}
          </p>
          <h2>Configuration</h2>
          <input placeholder="filter" value={filter} onChange={(e) => setFilter(e.target.value)} />
          <Configs entries={b.configs} filter={filter} />
        </>
      )}
    </Status>
  );
}

export function Topics() {
  const state = useApi<TopicSummary[]>("/topics", REFRESH_MS);
  return (
    <Status state={state}>
      {(topics) => (
        <>
          <h1>Topics</h1>
          <p className="muted">
            The <span className="mono">ex11.*</span> topics this console's Kafka identity may describe.{" "}
            <Badge kind="info">GitOps</Badge> topics are owned by a <span className="mono">KafkaTopic</span> resource:
            their structure is changed in Git, not here.
          </p>
          <table>
            <thead>
              <tr>
                <th>Topic</th>
                <th>Partitions</th>
                <th>RF</th>
                <th>min ISR</th>
                <th>Health</th>
                <th>Cleanup</th>
                <th>Retention</th>
                <th>Records</th>
                <th>Size</th>
              </tr>
            </thead>
            <tbody>
              {topics.map((t) => (
                <tr key={t.name}>
                  <td>
                    <a className="mono" href={href("topics", t.name)}>
                      {t.name}
                    </a>{" "}
                    {t.gitops && <Badge kind="info">GitOps</Badge>}
                  </td>
                  <td>{t.partitions}</td>
                  <td>{t.replication_factor}</td>
                  <td>{t.min_insync_replicas ?? "–"}</td>
                  <td>
                    {t.offline > 0 ? (
                      <Badge kind="bad">{t.offline} offline</Badge>
                    ) : t.under_replicated > 0 ? (
                      <Badge kind="warn">{t.under_replicated} under-replicated</Badge>
                    ) : (
                      <Badge kind="ok">in sync</Badge>
                    )}
                  </td>
                  <td>{t.cleanup_policy ?? "–"}</td>
                  <td>
                    {duration(t.retention_ms)} / {retentionBytes(t.retention_bytes)}
                  </td>
                  <td>{num(t.records)}</td>
                  <td>{bytes(t.size_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <CreateTopic onDone={state.reload} />
        </>
      )}
    </Status>
  );
}

export function Topic({ name }: { name: string }) {
  const state = useApi<TopicDetail>(`/topics/${encodeURIComponent(name)}`, REFRESH_MS);
  const [filter, setFilter] = useState("");
  const [showAll, setShowAll] = useState(false);
  return (
    <Status state={state}>
      {(t) => (
        <>
          <p className="crumbs">
            <a href={href("topics")}>Topics</a> / {t.name}
          </p>
          <h1 className="mono">{t.name}</h1>
          <p>
            <a href={href("topics", t.name, "messages")}>Messages</a> · <a href={href("topics", t.name, "tail")}>Live tail</a>
            {t.schema !== null && (
              <>
                {" "}
                · schema <a href={href("schemas", t.schema)}>{t.schema}</a>
              </>
            )}
          </p>
          <NoMetrics metrics={t.metrics} />
          {t.gitops && (
            <p>
              <Badge kind="info">GitOps</Badge> Managed by{" "}
              <span className="mono">
                {t.gitops.kind} {t.gitops.namespace}/{t.gitops.name}
              </span>
              : partitions and configs change in Git; the Topic Operator reverts other changes.
            </p>
          )}
          <h2>Partitions</h2>
          <table>
            <thead>
              <tr>
                <th>Partition</th>
                <th>Leader</th>
                <th>Replicas</th>
                <th>ISR</th>
                <th>Log start</th>
                <th>Log end</th>
                <th>Records</th>
                <th>Records/s</th>
                <th>Size</th>
              </tr>
            </thead>
            <tbody>
              {t.partitions.map((p) => (
                <tr key={p.id}>
                  <td>
                    <a href={href("topics", t.name, "partitions", p.id)}>{p.id}</a>{" "}
                    {p.offline && <Badge kind="bad">offline</Badge>}
                    {p.under_replicated && <Badge kind="warn">under-replicated</Badge>}
                  </td>
                  <td>{p.leader}</td>
                  <td>{p.replicas.join(", ")}</td>
                  <td>{p.isr.join(", ")}</td>
                  <td>{num(p.log_start_offset)}</td>
                  <td>{num(p.log_end_offset)}</td>
                  <td>{num(p.records)}</td>
                  <td>{num(p.records_per_sec, 1)}</td>
                  <td>{bytes(p.size_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <TopicAdmin t={t} onDone={state.reload} />
          <h2>Configuration</h2>
          <label>
            <input type="checkbox" checked={showAll} onChange={(e) => setShowAll(e.target.checked)} /> show defaults
          </label>{" "}
          <input placeholder="filter" value={filter} onChange={(e) => setFilter(e.target.value)} />
          <Configs entries={showAll ? t.configs : t.configs.filter((c) => !c.is_default)} filter={filter} />
          <h2>ACLs on this topic</h2>
          <p className="muted">
            Every <span className="mono">KafkaUser</span> rule that matches the topic (literal, prefix or{" "}
            <span className="mono">*</span>). See <a href={href("acls")}>all ACLs</a>.
          </p>
          <AclTable entries={t.acls} />
          {t.kafka_topic !== null && t.kafka_topic !== undefined && (
            <>
              <h2>KafkaTopic resource</h2>
              <pre className="yaml">{JSON.stringify(t.kafka_topic, null, 2)}</pre>
            </>
          )}
        </>
      )}
    </Status>
  );
}

export function Partition({ topic, id }: { topic: string; id: string }) {
  const state = useApi<PartitionDetail>(
    `/topics/${encodeURIComponent(topic)}/partitions/${encodeURIComponent(id)}`,
    REFRESH_MS,
  );
  return (
    <Status state={state}>
      {(d) => (
        <>
          <p className="crumbs">
            <a href={href("topics")}>Topics</a> / <a href={href("topics", d.topic)}>{d.topic}</a> / partition{" "}
            {d.partition.id}
          </p>
          <h1>
            <span className="mono">{d.topic}</span> / {d.partition.id}
          </h1>
          <p>
            <a href={hrefQuery(["topics", d.topic, "messages"], { partition: d.partition.id })}>Messages</a> ·{" "}
            <a href={hrefQuery(["topics", d.topic, "messages"], { partition: d.partition.id, offset: d.partition.log_start_offset })}>
              from the log start
            </a>{" "}
            · <a href={hrefQuery(["topics", d.topic, "tail"], { partition: d.partition.id })}>Live tail</a>
          </p>
          <NoMetrics metrics={d.metrics} />
          <dl className="facts">
            <dt>Leader</dt>
            <dd>{d.partition.leader}</dd>
            <dt>Log start offset</dt>
            <dd>{num(d.partition.log_start_offset)}</dd>
            <dt>Log end offset</dt>
            <dd>{num(d.partition.log_end_offset)}</dd>
            <dt>Records</dt>
            <dd>{num(d.partition.records)}</dd>
            <dt>Records/s (2 min)</dt>
            <dd>{num(d.partition.records_per_sec, 1)}</dd>
            <dt>State</dt>
            <dd>
              {d.partition.offline ? (
                <Badge kind="bad">offline</Badge>
              ) : d.partition.under_replicated ? (
                <Badge kind="warn">under-replicated</Badge>
              ) : (
                <Badge kind="ok">in sync</Badge>
              )}
            </dd>
          </dl>
          <h2>Replicas</h2>
          <table>
            <thead>
              <tr>
                <th>Broker</th>
                <th>Role</th>
                <th>In sync</th>
                <th>Log end offset</th>
                <th>Size</th>
              </tr>
            </thead>
            <tbody>
              {d.replicas.map((r) => (
                <tr key={r.broker}>
                  <td>
                    <a href={href("brokers", r.broker)}>{r.broker}</a>
                  </td>
                  <td>{r.leader ? <Badge kind="info">leader</Badge> : "follower"}</td>
                  <td>{r.in_sync ? <Badge kind="ok">yes</Badge> : <Badge kind="bad">no</Badge>}</td>
                  <td>{num(r.log_end_offset)}</td>
                  <td>{bytes(r.size_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </Status>
  );
}
