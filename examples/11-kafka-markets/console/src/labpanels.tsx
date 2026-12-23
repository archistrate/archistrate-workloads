// The Lab's K.4b panels (DESIGN §5.1, §7.5, §11.1): the 8 lab consumers and
// their per-instance actions, "Publish N events" over market-sim's bounded
// runs, the timeline with a group's evidence, and the read-only brokers.
import type { ReactNode } from "react";
import { useState } from "react";
import type {
  BrokersView,
  EvidenceView,
  LabChange,
  LabComponent,
  LabEvent,
  LabInstance,
  LabRun,
  ScratchInfo,
  TimelineView,
} from "./api.ts";
import { send } from "./api.ts";
import { Outcome, useAction, useIsAdmin } from "./admin.tsx";
import { Badge, Field, Status } from "./components.tsx";
import { bytes, num } from "./format.ts";
import { useApi } from "./hooks.ts";
import type { JsonSchema, Spec } from "./lab.tsx";
import { ConsumerDetails, Input, coerce, deref, heartbeat, phaseBadge, problem, show } from "./lab.tsx";
import { href, queryString } from "./router.ts";

const SCRATCH_PREFIX = "ex11.scratch.";
const MIB = 1 << 20;

// "21:40:03.798" from the payloads' RFC 3339.
function clock(at: string | null | undefined): string {
  return at ? at.slice(11, 23) : "–";
}

// UTC as the experiment names use it: 20261221t180000z.
function utcStamp(): string {
  return new Date().toISOString().replace(/[-:]/g, "").replace(/\.\d+Z$/, "z").toLowerCase();
}

// ---------------------------------------------------------------- lab consumers

function stateBadge(state: unknown): ReactNode {
  const s = String(state ?? "stopped");
  const kind = s === "running" ? "ok" : s === "paused" ? "warn" : s === "crashed" ? "bad" : "info";
  return <Badge kind={kind}>{s}</Badge>;
}

function InstanceRow({ c, i, onDone }: { c: LabComponent; i: LabInstance; onDone: () => void }) {
  const admin = useIsAdmin();
  const a = useAction();
  const [delay, setDelay] = useState("");
  const [crashAfter, setCrashAfter] = useState("");
  const n = i.ordinal ?? 0;
  const path = `/lab/${encodeURIComponent(c.name)}/instances/${n}`;
  const patch = (label: string, spec: Spec) =>
    void a.run(async () => {
      const r = await send<LabChange>("PATCH", path, { spec });
      onDone();
      return `${label}: generation ${r.generation}.`;
    });
  const own = i.overrides && !i.overrides.reset ? i.overrides.spec : {};
  const cs = i.consumer;
  return (
    <>
      <tr>
        <td className="mono">{i.instance}</td>
        <td>{phaseBadge(i.phase)}</td>
        <td>{stateBadge(i.desired?.state)}</td>
        <td className="small mono">
          {String(i.effective.group ?? "–")}
          <br />
          {String(i.effective.topic ?? "–")}
        </td>
        <td className="small">
          {cs ? (
            <>
              {cs.partitions.map((p) => p.partition).join(", ") || "none"} · lag {num(cs.lag)}
              {cs.paused && <Badge kind="warn">paused</Badge>}
            </>
          ) : (
            "not in a group"
          )}
        </td>
        <td>{num(i.rates?.events_per_s, 0)}</td>
        <td className="small">
          {num(cs?.totals?.records)} rec · {num(cs?.totals?.commits)} commits
        </td>
        <td className="small mono">{Object.keys(own).length > 0 ? show(own) : <span className="muted">none</span>}</td>
        <td>{i.in_sync ? <Badge kind="ok">in sync</Badge> : <Badge kind="warn">pending {String(i.generation)}</Badge>}</td>
        <td className="small">{heartbeat(i)}</td>
      </tr>
      {(admin || i.message) && (
        <tr>
          <td />
          <td colSpan={9}>
            {i.message && <div className={i.phase === "crashed" ? "muted small" : "error small"}>{i.message}</div>}
            {admin && (
              <span className="nowrap">
                <button type="button" disabled={a.busy} onClick={() => patch("Start", { state: "running" })}>
                  Start
                </button>{" "}
                <button type="button" disabled={a.busy} title="Stays in the group: keeps its partitions, lag grows" onClick={() => patch("Pause", { state: "paused" })}>
                  Pause
                </button>{" "}
                <button type="button" disabled={a.busy} title="Commits, then close(): leaves the group, its partitions move at once" onClick={() => patch("Stop", { state: "stopped" })}>
                  Stop
                </button>{" "}
                <button
                  type="button"
                  className="danger"
                  disabled={a.busy}
                  title="exit 137 without leaving or committing: its partitions move after session.timeout.ms"
                  onClick={() => patch("Crash", { state: "crashed" })}
                >
                  Crash
                </button>{" "}
                <span className="small">
                  slow{" "}
                  <input type="number" min={0} max={600000} placeholder="ms/record" style={{ width: "7em" }} value={delay} onChange={(e) => setDelay(e.target.value)} />
                  <button type="button" disabled={a.busy} onClick={() => patch("Processing delay", { processing_delay_ms: delay === "" ? null : Number(delay) })}>
                    Set
                  </button>{" "}
                  crash after{" "}
                  <input type="number" min={1} placeholder="records" style={{ width: "7em" }} value={crashAfter} onChange={(e) => setCrashAfter(e.target.value)} />
                  <button type="button" disabled={a.busy} onClick={() => patch("Crash after", { crash_after: crashAfter === "" ? null : Number(crashAfter) })}>
                    Set
                  </button>
                </span>{" "}
                <button
                  type="button"
                  className="link"
                  title="Tombstone this instance's overrides: the shared settings apply"
                  disabled={a.busy || Object.keys(own).length === 0}
                  onClick={() =>
                    void a.run(async () => {
                      const r = await send<LabChange>("DELETE", path, {});
                      onDone();
                      return `Overrides of ${i.instance} reset: generation ${r.generation}.`;
                    })
                  }
                >
                  ↺ overrides
                </button>
              </span>
            )}
            <Outcome result={a.result} />
            {cs && cs.partitions.length > 0 && (
              <details>
                <summary className="small">Partitions</summary>
                <ConsumerDetails cs={cs} />
              </details>
            )}
          </td>
        </tr>
      )}
    </>
  );
}

// The 8 instances (DESIGN §7.5): each starts stopped; the Lab or a script starts what an experiment needs.
export function LabConsumers({ c, onDone }: { c: LabComponent; onDone: () => void }) {
  const rows = [...c.instances].sort((x, y) => (x.ordinal ?? 0) - (y.ordinal ?? 0));
  return (
    <>
      <p className="small">
        <b>Pause is not stop.</b> <i>Pause</i> keeps the instance in its group with its partitions (no rebalance), so
        their lag grows. <i>Stop</i> commits and calls <span className="mono">close()</span>: the member leaves and its
        partitions move within one rebalance (a <i>static</i> member doesn't leave: they wait for the session timeout).{" "}
        <i>Crash</i> exits 137 without leaving or committing: the partitions move only after{" "}
        <span className="mono">session.timeout.ms</span>, or never if a static member returns in time, and the new owner
        reprocesses what wasn't committed. <i>Slow</i> sleeps per record; a batch past{" "}
        <span className="mono">max.poll.interval.ms</span> gets the member kicked out.
      </p>
      <details>
        <summary className="small">Run G6 from here (DESIGN §11.1), or with experiments/G6.sh</summary>
        <ol className="small">
          <li>
            Publish N events (below): create <span className="mono">ex11.scratch.g6-&lt;UTC&gt;</span> with 6 partitions,
            100,000 events, seed 42, pace max.
          </li>
          <li>
            Shared settings: that topic, group <span className="mono">ex11.lab-consumer.g6-&lt;UTC&gt;</span>, preset{" "}
            <i>g6</i>. Start lab-consumer-0 and -1: each takes 3 partitions.
          </li>
          <li>At t = 30 s, stop -1 (variants: crash; pause; crash with static membership on).</li>
          <li>Watch the Timeline (filter by the group): -1 leaves, -0 is assigned all 6; lag grows only on the moved ones.</li>
          <li>At t = 60 s, start -1: cooperative-sticky moves 3 partitions back.</li>
          <li>The Timeline's evidence shows the moves and their times, the duplicates and the gaps (expected 0).</li>
        </ol>
      </details>
      {rows.length === 0 ? (
        <p className="muted">No instance reported yet (StatefulSet lab-consumer, {c.instance_count} pods).</p>
      ) : (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Instance</th>
                <th>Phase</th>
                <th>Desired</th>
                <th>Group / topic</th>
                <th>Partitions · lag</th>
                <th>Rec/s</th>
                <th>Totals</th>
                <th>Overrides</th>
                <th>Generation</th>
                <th>Heartbeat</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((i) => (
                <InstanceRow key={i.instance} c={c} i={i} onDone={onDone} />
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

// ---------------------------------------------------------------- publish N events

const RUN_FIELDS = ["count", "seed", "universe", "key_mode", "delivery", "acks", "linger_ms", "partitioner", "buffer_kb", "on_full"] as const;

function runEnded(r: LabRun): boolean {
  if (!r.control || r.control.reset) return true;
  const s = r.state;
  return s !== null && ["done", "failed", "cancelled"].includes(s.phase) && (s.message ?? "").includes(`generation=${r.control.generation}`);
}

function Progress({ r }: { r: LabRun }) {
  const s = r.state;
  if (!s) return <span className="muted">waiting for market-sim</span>;
  const pct = s.count > 0 ? Math.min(100, (100 * s.delivered) / s.count) : 0;
  return (
    <span className="nowrap">
      <progress max={100} value={pct} /> {num(s.delivered)} / {num(s.count)}
    </span>
  );
}

// "Publish N events" (DESIGN §3.1): a deterministic generator run into a topic, next to the continuous stream.
export function Runs({ runs, root, onDone }: { runs: LabRun[]; root: JsonSchema; onDone: () => void }) {
  const admin = useIsAdmin();
  const a = useAction();
  const scratch = useApi<ScratchInfo>("/scratch", 10000);
  const schema = deref(root, root.$defs?.market_sim_run ?? {});
  const props = Object.fromEntries(Object.entries(schema.properties ?? {}).map(([k, s]) => [k, deref(root, s)]));
  const [draft, setDraft] = useState<Spec>({ count: "100000", seed: "42" });
  const [target, setTarget] = useState("");
  const [create, setCreate] = useState(true);
  const [partitions, setPartitions] = useState("6");
  const [retention, setRetention] = useState("1");
  const [pace, setPace] = useState("max");
  const [runId, setRunId] = useState("");

  const spec: Spec = {};
  const problems: string[] = [];
  for (const k of RUN_FIELDS) {
    const s = props[k];
    if (!s || draft[k] === undefined || draft[k] === null || draft[k] === "") continue;
    const v = coerce(s, draft[k]);
    const p = problem(s, v);
    if (p) problems.push(`${k}: ${p}`);
    spec[k] = v;
  }
  spec.pace = pace === "max" ? "max" : Number(pace);
  const name = target.startsWith("ex11.") ? target : `${SCRATCH_PREFIX}${target}`;
  spec.target = name;
  if (spec.count === undefined) problems.push("count is required");
  if (pace !== "max" && !(Number(pace) >= 1)) problems.push("pace: max or ≥ 1 event/s");
  const exists = scratch.data?.topics.some((t) => t.name === name) ?? false;

  const publish = () =>
    void a.run(async () => {
      if (create && !exists && name.startsWith(SCRATCH_PREFIX)) {
        await send("POST", "/topics", {
          name,
          partitions: Number(partitions),
          configs: { "retention.bytes": String(Number(retention) * MIB) },
        });
      }
      const r = await send<{ id: string; generation: number }>("POST", "/lab/runs", {
        id: runId === "" ? undefined : runId,
        spec,
      });
      onDone();
      return `Run ${r.id} written (generation ${r.generation}): market-sim publishes ${num(Number(spec.count))} events into ${name}.`;
    });

  return (
    <section>
      <h2>Publish N events</h2>
      <p className="muted small">
        A bounded run of market-sim (key <span className="mono">market-sim/run/&lt;id&gt;</span>): exactly{" "}
        <i>count</i> trades of the market of (seed, universe), the same events every time, next to the continuous stream.
        Progress comes back on <span className="mono">ex11.lab.state.v1</span>; a restart of market-sim resumes the run,
        and a cancel is a tombstone.
      </p>
      {admin && (
        <form className="toolbar" onSubmit={(e) => e.preventDefault()}>
          <Field label="Target topic">
            <input
              className="mono"
              list="run-targets"
              value={target}
              placeholder={`g6-${utcStamp()}`}
              onChange={(e) => setTarget(e.target.value)}
              size={36}
            />
            <datalist id="run-targets">
              {scratch.data?.topics.map((t) => <option key={t.name} value={t.name} />)}
              <option value="ex11.markets.trades.v1" />
            </datalist>
          </Field>
          <Field label="Create it (scratch)">
            <input
              type="checkbox"
              checked={create && !exists && name.startsWith(SCRATCH_PREFIX)}
              disabled={exists || !name.startsWith(SCRATCH_PREFIX)}
              onChange={(e) => setCreate(e.target.checked)}
            />
          </Field>
          {create && !exists && name.startsWith(SCRATCH_PREFIX) && (
            <>
              <Field label="Partitions">
                <input type="number" min={1} max={12} value={partitions} onChange={(e) => setPartitions(e.target.value)} style={{ width: "4em" }} />
              </Field>
              <Field label="retention.bytes (MiB/partition)">
                <input type="number" min={1} max={32} value={retention} onChange={(e) => setRetention(e.target.value)} style={{ width: "4em" }} />
              </Field>
            </>
          )}
          {RUN_FIELDS.map((k) =>
            props[k] ? (
              <Field key={k} label={props[k].title ?? k}>
                <Input schema={props[k]} value={draft[k]} disabled={false} onChange={(v) => setDraft({ ...draft, [k]: v })} />
              </Field>
            ) : null,
          )}
          <Field label="Pace (max or events/s)">
            <input value={pace} onChange={(e) => setPace(e.target.value)} style={{ width: "6em" }} />
          </Field>
          <Field label="Run id (optional)">
            <input className="mono" value={runId} placeholder="r<UTC>" onChange={(e) => setRunId(e.target.value)} size={20} />
          </Field>
          <button type="button" disabled={a.busy || target === "" || problems.length > 0} onClick={publish}>
            Publish
          </button>
          {problems.length > 0 && <span className="error small">{problems.join("; ")}</span>}
        </form>
      )}
      {admin && scratch.data && (
        <p className="muted small">
          Scratch budget {bytes(scratch.data.used_bytes)} of {bytes(scratch.data.budget_bytes)} in use; a new topic adds
          partitions × retention.bytes ({bytes(Number(partitions) * Number(retention) * MIB)}).
        </p>
      )}
      <Outcome result={a.result} />
      {runs.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>Run</th>
              <th>Target</th>
              <th>Progress (delivered)</th>
              <th>Phase</th>
              <th>Started</th>
              <th>Finished</th>
              <th>Spec</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {runs.map((r) => (
              <tr key={r.id}>
                <td className="mono">{r.id}</td>
                <td className="mono">
                  {r.state?.target ?? String(r.control?.spec.target ?? "–")}
                </td>
                <td>
                  <Progress r={r} />
                </td>
                <td>
                  {r.state ? phaseBadge(r.state.phase) : "–"}
                  {r.control?.reset && <Badge kind="warn">cancelled</Badge>}
                  {r.state?.message && <span className="muted small"> {r.state.message}</span>}
                  {(r.state?.dropped ?? 0) > 0 && <Badge kind="warn">{num(r.state?.dropped ?? 0)} dropped</Badge>}
                  {r.state?.producer && (
                    <div className="muted small">
                      {r.state.producer.records_per_batch} records/batch, {bytes(r.state.producer.sent_bytes)} sent, waited{" "}
                      {Math.round(r.state.producer.queue_ms_avg)} ms, throttled up to {r.state.producer.throttle_ms_max} ms
                      {(r.state.producer.disconnects ?? 0) > 0 && `, ${num(r.state.producer.disconnects ?? 0)} connections lost`}
                    </div>
                  )}
                </td>
                <td className="small">{clock(r.state?.started_at)}</td>
                <td className="small">{clock(r.state?.finished_at)}</td>
                <td className="small mono">{r.control && !r.control.reset ? show(r.control.spec) : "–"}</td>
                <td>
                  {admin && !runEnded(r) && (
                    <button
                      type="button"
                      disabled={a.busy}
                      onClick={() =>
                        void a.run(async () => {
                          await send("DELETE", `/lab/runs/${encodeURIComponent(r.id)}`, {});
                          onDone();
                          return `Run ${r.id} cancelled (a tombstone).`;
                        })
                      }
                    >
                      Cancel
                    </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}

// ---------------------------------------------------------------- timeline and evidence

function partitionsOf(d: Record<string, unknown>): string {
  const ps = d.partitions as { partition: number }[] | undefined;
  return ps ? ps.map((p) => p.partition).join(",") : "";
}

function summary(e: LabEvent): string {
  const d = e.details ?? {};
  switch (e.kind) {
    case "processed":
      return `p${String(d.partition)} ${String(d.first)}–${String(d.last)} (${num(Number(d.records))})`;
    case "assigned":
    case "revoked":
    case "lost":
    case "stopped":
    case "paused":
    case "resumed":
      return `[${partitionsOf(d)}]${d.commit ? ` commit ${String(d.commit)}` : ""}${d.reason ? ` · ${String(d.reason)}` : ""}`;
    case "crashed":
      return `[${partitionsOf(d)}] ${String(d.reason)} after ${num(Number(d.records_since_join))} records (generation ${String(d.generation)})`;
    case "committed":
      return ((d.offsets as { partition: number; offset: number }[]) ?? []).map((o) => `p${o.partition}@${o.offset}`).join(" ");
    case "joined":
      return `${String(d.topic)} ${String(d.protocol)} commit=${String(d.commit)}${d.static_membership ? " static" : ""}`;
    case "lab-action":
      return `${String(d.action)} ${String(d.target)} ${d.spec ? show(d.spec) : ""}`;
    case "marker":
      return String(d.label);
    default:
      return show(Object.fromEntries(Object.entries(d).filter(([k]) => k !== "effective")));
  }
}

function kindBadge(kind: string): ReactNode {
  const k =
    kind === "lab-action" || kind === "marker"
      ? "warn"
      : kind === "crashed" || kind === "lost" || kind.endsWith("error")
        ? "bad"
        : kind === "assigned" || kind === "joined"
          ? "ok"
          : "info";
  return <Badge kind={k}>{kind}</Badge>;
}

function Evidence({ group, topic }: { group: string; topic: string | null }) {
  const q = queryString({ group, topic: topic ?? undefined });
  const ev = useApi<EvidenceView>(`/lab/evidence${q}`, 5000);
  return (
    <Status state={ev}>
      {(v) => {
        const e = v.evidence;
        return (
          <>
            <p className="small">
              Evidence of <span className="mono">{e.group}</span> on <span className="mono">{e.topic}</span> ({num(e.events)}{" "}
              events from {clock(v.first_event)} to {clock(v.last_event)}):{" "}
              {e.gaps === 0 ? <Badge kind="ok">no gaps</Badge> : <Badge kind="bad">{num(e.gaps)} offsets never processed</Badge>}
              {e.duplicates === 0 ? <Badge kind="ok">no duplicates</Badge> : <Badge kind="warn">{num(e.duplicates)} processed twice</Badge>}
              {e.moved.length > 0 && <Badge kind="info">moved: {e.moved.join(", ")}</Badge>}
              {!v.complete && <Badge kind="warn">the timeline buffer doesn't reach back to the group's join</Badge>} ·{" "}
              {num(e.covered)} offsets processed, {num(e.records)} records with duplicates.
            </p>
            <table className="compact">
              <thead>
                <tr>
                  <th>Partition</th>
                  <th>Owners</th>
                  <th>Moves (release → assignment)</th>
                  <th>Processed by</th>
                  <th>Duplicates</th>
                  <th>Gaps</th>
                  <th>Unconsumed</th>
                </tr>
              </thead>
              <tbody>
                {e.partitions.map((p) => (
                  <tr key={p.partition}>
                    <td>{p.partition}</td>
                    <td className="small mono">{p.owners.map((o) => o.instance.replace("lab-consumer-", "#")).join(" → ") || "–"}</td>
                    <td className="small">
                      {p.moves.map((m, i) => (
                        <div key={i}>
                          {m.from.replace("lab-consumer-", "#")} → {m.to.replace("lab-consumer-", "#")}: {m.released_by} at {clock(m.released_at)}, assigned{" "}
                          {num(m.seconds, 1)} s later
                        </div>
                      ))}
                    </td>
                    <td className="small">
                      {Object.entries(p.processed_by)
                        .map(([k, n]) => `${k.replace("lab-consumer-", "#")} ${num(n)}`)
                        .join(" · ")}
                    </td>
                    <td className={p.duplicates > 0 ? "small pending" : "small"}>
                      {num(p.duplicates)}
                      {p.overlaps.map((o, i) => (
                        <div key={i} className="mono">
                          {o.first}–{o.last} ({(o.instances ?? []).map((x) => x.replace("lab-consumer-", "#")).join("+")})
                        </div>
                      ))}
                    </td>
                    <td className={p.gaps > 0 ? "small error" : "small"}>
                      {num(p.gaps)}
                      {p.missing.map((o, i) => (
                        <div key={i} className="mono">
                          {o.first}–{o.last}
                        </div>
                      ))}
                    </td>
                    <td className="small">{p.unconsumed === undefined ? "–" : num(p.unconsumed)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </>
        );
      }}
    </Status>
  );
}

// The event timeline of every component (DESIGN §5.1), with the Lab's actions marked.
export function TimelinePanel() {
  const [group, setGroup] = useState("");
  const [instance, setInstance] = useState("");
  const [hideProcessed, setHideProcessed] = useState(true);
  const q = queryString({
    group: group || undefined,
    instance: instance || undefined,
    kind: undefined,
    limit: "400",
  });
  const t = useApi<TimelineView>(`/lab/timeline${q}`, 3000);
  return (
    <section>
      <h2>Timeline</h2>
      <p className="muted small">
        <span className="mono">ex11.lab.events.v1</span>: every component's starts, stops, crashes, spec changes,
        assignments, commits and processed ranges (one per partition per second), and the Lab's actions (marked).
      </p>
      <Status state={t}>
        {(v) => {
          const sel = v.groups.find((g) => g.group === group);
          const instances = [...new Set(v.events.map((e) => e.instance))].sort();
          const events = [...v.events].reverse().filter((e) => !(hideProcessed && e.kind === "processed"));
          return (
            <>
              <form className="toolbar" onSubmit={(e) => e.preventDefault()}>
                <Field label="Group">
                  <select value={group} onChange={(e) => setGroup(e.target.value)}>
                    <option value="">all events</option>
                    {v.groups.map((g) => (
                      <option key={g.group} value={g.group}>
                        {g.group} (last {clock(g.last_at)})
                      </option>
                    ))}
                  </select>
                </Field>
                <Field label="Instance">
                  <select value={instance} onChange={(e) => setInstance(e.target.value)}>
                    <option value="">all</option>
                    {instances.map((i) => (
                      <option key={i} value={i}>
                        {i}
                      </option>
                    ))}
                  </select>
                </Field>
                <Field label="Hide processed ranges">
                  <input type="checkbox" checked={hideProcessed} onChange={(e) => setHideProcessed(e.target.checked)} />
                </Field>
                <span className="muted small">
                  {num(v.matching)} matching; the console keeps the last {num(v.buffer.max)} events (from {clock(v.buffer.from)})
                </span>
              </form>
              {group !== "" && (
                <>
                  <Evidence group={group} topic={sel?.topic ?? null} />
                  <p className="small">
                    Lag per partition: the group's page <a href={href("groups", group)}>{group}</a>.
                  </p>
                </>
              )}
              <div className="scroll" style={{ maxHeight: "28rem", overflowY: "auto" }}>
                <table className="compact">
                  <thead>
                    <tr>
                      <th>Time (UTC)</th>
                      <th>Component / instance</th>
                      <th>Kind</th>
                      <th>Details</th>
                    </tr>
                  </thead>
                  <tbody>
                    {events.map((e, i) => (
                      <tr key={`${e.at}-${i}`} className={e.kind === "lab-action" || e.kind === "marker" ? "edited" : ""}>
                        <td className="mono small">{clock(e.at)}</td>
                        <td className="mono small">
                          {e.component === e.instance.replace(/-\d+$/, "") ? e.instance : `${e.component}/${e.instance}`}
                        </td>
                        <td>{kindBadge(e.kind)}</td>
                        <td className="small mono">{summary(e)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          );
        }}
      </Status>
    </section>
  );
}

// ---------------------------------------------------------------- brokers (read-only)

export function Brokers() {
  const b = useApi<BrokersView>("/lab/brokers", 10000);
  return (
    <section>
      <h2>Brokers (read-only)</h2>
      <Status state={b}>
        {(v) => {
          const ex = new Map(v.ex11.brokers.map((x) => [x.id, x]));
          const quorum = new Map(v.cluster.quorum.map((q) => [q.node, q]));
          return (
            <>
              <table className="compact">
                <thead>
                  <tr>
                    <th>Broker</th>
                    <th>Quorum</th>
                    <th title="All topics (Prometheus)">Leaders</th>
                    <th title="All topics (Prometheus)">Under-replicated</th>
                    <th>ex11 leaders</th>
                    <th>ex11 replicas</th>
                    <th>ex11 in ISR</th>
                  </tr>
                </thead>
                <tbody>
                  {v.cluster.brokers.map((br) => {
                    const e = ex.get(br.id);
                    const q = quorum.get(br.id);
                    return (
                      <tr key={br.id}>
                        <td>
                          <a href={href("brokers", br.id)}>{br.id}</a> <span className="muted small">{br.host}</span>{" "}
                          {br.controller && <Badge kind="info">active controller</Badge>}
                        </td>
                        <td className="small">{q?.state ?? "–"}</td>
                        <td>{num(br.leaders)}</td>
                        <td className={(br.under_replicated ?? 0) > 0 ? "error" : ""}>{num(br.under_replicated)}</td>
                        <td>{num(e?.leaders)}</td>
                        <td>{num(e?.replicas)}</td>
                        <td className={e && e.in_isr < e.replicas ? "error" : ""}>{num(e?.in_isr)}</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
              <p className="small">
                {v.ex11.topics} ex11 topics, {v.ex11.partitions} partitions:{" "}
                {v.ex11.under_replicated.length === 0 ? (
                  <Badge kind="ok">every ISR complete</Badge>
                ) : (
                  <Badge kind="bad">{v.ex11.under_replicated.length} under-replicated</Badge>
                )}
                {v.ex11.offline.length > 0 && <Badge kind="bad">{v.ex11.offline.length} offline</Badge>}{" "}
                <span className="muted">Stopping a broker is {v.stop_a_broker}.</span>
              </p>
              {[...v.ex11.offline, ...v.ex11.under_replicated].length > 0 && (
                <table className="compact">
                  <tbody>
                    {[...v.ex11.offline, ...v.ex11.under_replicated].map((p) => (
                      <tr key={`${p.topic}/${p.partition}`}>
                        <td className="mono small">
                          <a href={href("topics", p.topic, "partitions", p.partition)}>
                            {p.topic}/{p.partition}
                          </a>
                        </td>
                        <td className="small">
                          leader {p.leader}, replicas {p.replicas.join(",")}, ISR {p.isr.join(",")}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </>
          );
        }}
      </Status>
    </section>
  );
}
