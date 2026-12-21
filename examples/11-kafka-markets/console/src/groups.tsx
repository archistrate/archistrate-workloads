import type { GroupDetail, GroupSummary, Point } from "./api.ts";
import { AclTable } from "./acls.tsx";
import { ResetOffsets } from "./admin.tsx";
import { Badge, Status } from "./components.tsx";
import { num } from "./format.ts";
import { useApi } from "./hooks.ts";
import { href, hrefQuery } from "./router.ts";

const REFRESH_MS = 5000;

function StateBadge({ state }: { state: string }) {
  const s = state.toLowerCase();
  const kind = s === "stable" ? "ok" : s === "empty" ? "info" : s.includes("rebalanc") || s === "assigning" || s === "reconciling" ? "warn" : "bad";
  return <Badge kind={kind}>{state}</Badge>;
}

export function Groups() {
  const state = useApi<GroupSummary[]>("/groups", REFRESH_MS);
  return (
    <Status state={state}>
      {(groups) => (
        <>
          <h1>Consumer groups</h1>
          <p className="muted">
            The <span className="mono">ex11.*</span> groups. <b>classic</b> groups rebalance through JoinGroup/SyncGroup
            and a client-side assignor; <b>consumer</b> groups (KIP-848) are assigned by the group coordinator. Lag here
            comes from Kafka Exporter (one scrape behind); a group's page computes it live.
          </p>
          {groups.length === 0 ? (
            <p>No groups yet: they appear when a lab consumer joins one (K.4) or an experiment runs.</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>Group</th>
                  <th>Protocol</th>
                  <th>State</th>
                  <th>Members</th>
                  <th>Assignor</th>
                  <th>Coordinator</th>
                  <th>Topics</th>
                  <th>Lag</th>
                </tr>
              </thead>
              <tbody>
                {groups.map((g) => (
                  <tr key={g.id}>
                    <td>
                      <a className="mono" href={href("groups", g.id)}>
                        {g.id}
                      </a>
                      {g.simple && <Badge kind="info">simple</Badge>}
                    </td>
                    <td>{g.protocol}</td>
                    <td>
                      <StateBadge state={g.state} />
                    </td>
                    <td>{g.members}</td>
                    <td>{g.assignor || "–"}</td>
                    <td>{g.coordinator ?? "–"}</td>
                    <td className="mono">{g.topics.join(", ") || "–"}</td>
                    <td>{num(g.lag)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </>
      )}
    </Status>
  );
}

// ---- charts

interface Line {
  name: string;
  points: Point[];
  color: string;
}

const COLORS = ["#2459c9", "#d9480f", "#2b8a3e", "#ae3ec9", "#e67700", "#0b7285", "#c2255c", "#5c940d"];

export function LineChart({ lines, windowSeconds }: { lines: Line[]; windowSeconds: number }) {
  const w = 720;
  const h = 180;
  const pad = 36;
  const end = Date.now() / 1000;
  const start = end - windowSeconds;
  const max = Math.max(1, ...lines.flatMap((l) => l.points.map((p) => p[1])));
  const x = (t: number) => pad + ((t - start) / windowSeconds) * (w - pad - 8);
  const y = (v: number) => h - 20 - (v / max) * (h - 36);
  return (
    <svg className="chart" viewBox={`0 0 ${w} ${h}`} width={w} height={h}>
      <line x1={pad} y1={h - 20} x2={w - 8} y2={h - 20} stroke="#c8ccd4" />
      <line x1={pad} y1={16} x2={pad} y2={h - 20} stroke="#c8ccd4" />
      <text x={pad - 4} y={20} textAnchor="end">
        {num(max)}
      </text>
      <text x={pad - 4} y={h - 20} textAnchor="end">
        0
      </text>
      <text x={pad} y={h - 4}>
        −{Math.round(windowSeconds / 60)} min
      </text>
      <text x={w - 8} y={h - 4} textAnchor="end">
        now
      </text>
      {lines.map((l) => (
        <polyline
          key={l.name}
          fill="none"
          stroke={l.color}
          strokeWidth={l.name === "total" ? 2 : 1}
          points={l.points.map(([t, v]) => `${x(t).toFixed(1)},${y(v).toFixed(1)}`).join(" ")}
        >
          <title>{l.name}</title>
        </polyline>
      ))}
    </svg>
  );
}

function Sparkline({ points }: { points: Point[] }) {
  if (points.length < 2) return <span className="muted">–</span>;
  const w = 120;
  const h = 22;
  const t0 = points[0]?.[0] ?? 0;
  const t1 = points[points.length - 1]?.[0] ?? 1;
  const max = Math.max(1, ...points.map((p) => p[1]));
  const d = points
    .map(([t, v]) => `${(((t - t0) / Math.max(1, t1 - t0)) * w).toFixed(1)},${(h - 2 - (v / max) * (h - 4)).toFixed(1)}`)
    .join(" ");
  return (
    <svg width={w} height={h}>
      <polyline fill="none" stroke="#2459c9" points={d} />
    </svg>
  );
}

// ---- one group

export function Group({ id }: { id: string }) {
  const state = useApi<GroupDetail>(`/groups/${encodeURIComponent(id)}`, REFRESH_MS);
  return (
    <Status state={state}>
      {(g) => {
        const history = new Map(g.history.partitions.map((p) => [`${p.topic}/${p.partition ?? ""}`, p.points]));
        const d = g.group;
        return (
          <>
            <p className="crumbs">
              <a href={href("groups")}>Groups</a> / {d.id}
            </p>
            <h1 className="mono">{d.id}</h1>
            <dl className="facts">
              <dt>State</dt>
              <dd>
                <StateBadge state={d.state} />
                {d.error && <span className="error"> {d.error}</span>}
              </dd>
              <dt>Protocol</dt>
              <dd>
                {d.protocol}
                {d.protocol === "consumer"
                  ? " (KIP-848: the coordinator computes the assignment, members reconcile to it)"
                  : " (classic: a leader member assigns with the client-side assignor)"}
              </dd>
              <dt>Assignor</dt>
              <dd>{d.assignor || "–"}</dd>
              <dt>Coordinator</dt>
              <dd>{d.coordinator === null ? "–" : <a href={href("brokers", d.coordinator)}>broker {d.coordinator}</a>}</dd>
              <dt>Total lag</dt>
              <dd>
                <b>{num(g.total_lag)}</b> records (log end − committed offset, summed over partitions)
              </dd>
            </dl>

            <h2>Lag, last {Math.round(g.history.window_seconds / 60)} minutes</h2>
            {!g.metrics ? (
              <p className="muted">Prometheus is not configured: no lag history.</p>
            ) : g.history.total.length === 0 ? (
              <p className="muted">
                No samples yet: Kafka Exporter reports a group once it has committed offsets, at the scrape interval.
              </p>
            ) : (
              <LineChart
                windowSeconds={g.history.window_seconds}
                lines={[
                  { name: "total", points: g.history.total, color: "#1d2330" },
                  ...g.history.partitions.map((p, i) => ({
                    name: `${p.topic}/${p.partition ?? "?"}`,
                    points: p.points,
                    color: COLORS[i % COLORS.length] ?? "#888",
                  })),
                ]}
              />
            )}

            <h2>Partitions</h2>
            <table>
              <thead>
                <tr>
                  <th>Topic</th>
                  <th>Partition</th>
                  <th>Committed</th>
                  <th>Log end</th>
                  <th>Lag</th>
                  <th>History</th>
                  <th>Member</th>
                </tr>
              </thead>
              <tbody>
                {g.partitions.map((p) => (
                  <tr key={`${p.topic}/${p.partition}`}>
                    <td>
                      <a className="mono" href={href("topics", p.topic)}>
                        {p.topic}
                      </a>
                    </td>
                    <td>
                      <a href={href("topics", p.topic, "partitions", p.partition)}>{p.partition}</a>
                    </td>
                    <td>
                      {p.committed === null ? (
                        <span className="muted">none</span>
                      ) : (
                        <a href={hrefQuery(["topics", p.topic, "messages"], { partition: p.partition, offset: p.committed })}>
                          {num(p.committed)}
                        </a>
                      )}
                    </td>
                    <td>{num(p.log_end)}</td>
                    <td>{num(p.lag)}</td>
                    <td>
                      <Sparkline points={history.get(`${p.topic}/${p.partition}`) ?? []} />
                    </td>
                    <td className="mono">{p.client_id === null ? <span className="muted">unassigned</span> : `${p.client_id} ${p.host}`}</td>
                  </tr>
                ))}
              </tbody>
            </table>

            <ResetOffsets
              id={d.id}
              topics={[...new Set(g.partitions.map((p) => p.topic))]}
              onDone={state.reload}
            />

            <h2>Members</h2>
            {d.members.length === 0 ? (
              <p className="muted">No members: the group is empty, its committed offsets stay until they expire.</p>
            ) : (
              <table>
                <thead>
                  <tr>
                    <th>Member id</th>
                    <th>Instance id</th>
                    <th>Client</th>
                    <th>Host</th>
                    <th>Assignment</th>
                  </tr>
                </thead>
                <tbody>
                  {d.members.map((m) => {
                    const owned = m.assignment.map((tp) => `${tp.topic}/${tp.partition}`).join(", ");
                    const target = m.target_assignment?.map((tp) => `${tp.topic}/${tp.partition}`).join(", ");
                    return (
                      <tr key={m.member_id}>
                        <td className="mono">{m.member_id}</td>
                        <td className="mono">{m.group_instance_id ?? <span className="muted">dynamic</span>}</td>
                        <td className="mono">{m.client_id}</td>
                        <td className="mono">{m.host}</td>
                        <td className="mono">
                          {owned || "–"}
                          {target !== undefined && target !== owned && (
                            <div>
                              <Badge kind="warn">target</Badge> {target || "–"}
                            </div>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            )}

            <h2>ACLs on this group</h2>
            <AclTable entries={g.acls} />
          </>
        );
      }}
    </Status>
  );
}
