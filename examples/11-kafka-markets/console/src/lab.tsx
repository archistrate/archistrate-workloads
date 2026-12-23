// The Lab area (K.3b, DESIGN §5.1): a form over the control plane. Each
// component's spec (what was asked, on ex11.lab.control.v1) sits next to its
// status (what its instances applied, on ex11.lab.state.v1). The form is built
// from control.v1.json, the schema the BFF and the components enforce; the BFF
// checks every change again, refuses viewers and audits each attempt.
import type { ReactNode } from "react";
import { Fragment, useState } from "react";
import type { AuditReport, ConsumerStatus, LabChange, LabComponent, LabInstance, LabView, SchemaView } from "./api.ts";
import { send } from "./api.ts";
import { AUDIT_TOPIC, Confirm, Outcome, useAction, useIsAdmin } from "./admin.tsx";
import { Badge, Status } from "./components.tsx";
import { num } from "./format.ts";
import { useApi } from "./hooks.ts";
import { href } from "./router.ts";
import { Brokers, LabConsumers, Runs, TimelinePanel } from "./labpanels.tsx";
import { ReconcilePanel } from "./reconcile.tsx";
import { SparkPanel, sparkBadge } from "./spark.tsx";

export interface JsonSchema {
  type?: string;
  enum?: unknown[];
  minimum?: number;
  maximum?: number;
  title?: string;
  description?: string;
  properties?: Record<string, JsonSchema>;
  required?: string[];
  $ref?: string;
  $defs?: Record<string, JsonSchema>;
}

export type Spec = Record<string, unknown>;

// One level of `#/$defs/<name>` references, merged with the referring schema.
export function deref(root: JsonSchema, s: JsonSchema): JsonSchema {
  const name = s.$ref?.replace(/^#\/\$defs\//, "");
  if (!name || !root.$defs?.[name]) return s;
  const { $ref: _ignored, ...rest } = s;
  return { ...deref(root, root.$defs[name]), ...rest };
}

// JSON with sorted keys: equality of resolved values.
export function canonical(v: unknown): string {
  if (v === null || typeof v !== "object") return JSON.stringify(v ?? null);
  if (Array.isArray(v)) return `[${v.map(canonical).join(",")}]`;
  const o = v as Record<string, unknown>;
  return `{${Object.keys(o)
    .sort()
    .map((k) => `${JSON.stringify(k)}:${canonical(o[k])}`)
    .join(",")}}`;
}

// RFC 7396 at the top level, as the BFF merges: null removes an override.
function merge(spec: Spec, patch: Spec): Spec {
  const out: Spec = { ...spec };
  for (const [k, v] of Object.entries(patch)) {
    if (v === null) delete out[k];
    else out[k] = v;
  }
  return out;
}

function disrupts(c: LabComponent, patch: Spec | null): string[] {
  const spec = c.control?.spec ?? {};
  const before = { ...c.defaults, ...spec };
  const after = { ...c.defaults, ...(patch === null ? {} : merge(spec, patch)) };
  return c.disruptive.filter((f) => canonical(before[f]) !== canonical(after[f]));
}

// Form values are kept as typed (numbers as strings) and coerced on submit.
export function coerce(s: JsonSchema, raw: unknown): unknown {
  if (raw === null || raw === undefined) return raw;
  if (s.type === "number" || s.type === "integer") return raw === "" ? undefined : Number(raw);
  if (s.type === "object" && s.properties && typeof raw === "object") {
    const out: Spec = {};
    for (const [k, sub] of Object.entries(s.properties)) {
      const v = coerce(sub, (raw as Spec)[k]);
      if (v !== undefined && v !== "") out[k] = v;
    }
    return out;
  }
  return raw;
}

export function problem(s: JsonSchema, v: unknown): string | null {
  if (v === undefined) return "required";
  if (s.enum) return s.enum.some((e) => canonical(e) === canonical(v)) ? null : `one of ${s.enum.join(", ")}`;
  if (s.type === "number" || s.type === "integer") {
    if (typeof v !== "number" || !Number.isFinite(v)) return "a number";
    if (s.type === "integer" && !Number.isInteger(v)) return "an integer";
    if (s.minimum !== undefined && v < s.minimum) return `≥ ${s.minimum}`;
    if (s.maximum !== undefined && v > s.maximum) return `≤ ${s.maximum}`;
  }
  if (s.type === "object" && s.properties) {
    const o = (v ?? {}) as Spec;
    for (const r of s.required ?? []) if (o[r] === undefined) return `${r} is required`;
    for (const [k, sub] of Object.entries(s.properties)) {
      if (o[k] !== undefined) {
        const p = problem(sub, o[k]);
        if (p) return `${k}: ${p}`;
      }
    }
  }
  return null;
}

export function show(v: unknown): string {
  if (v === undefined || v === null) return "–";
  if (typeof v === "object") {
    return Object.entries(v as Spec)
      .map(([k, x]) => `${k}=${String(x)}`)
      .join(", ");
  }
  return String(v);
}

export function Input({
  schema,
  value,
  disabled,
  onChange,
}: {
  schema: JsonSchema;
  value: unknown;
  disabled: boolean;
  onChange: (v: unknown) => void;
}) {
  if (schema.enum) {
    const unset = value === undefined || value === null;
    return (
      <select value={unset ? "" : String(value)} disabled={disabled} onChange={(e) => onChange(e.target.value === "" ? null : e.target.value)}>
        {unset && <option value="">– (not set)</option>}
        {schema.enum.map((e) => (
          <option key={String(e)} value={String(e)}>
            {String(e)}
          </option>
        ))}
      </select>
    );
  }
  if (schema.type === "boolean") {
    return <input type="checkbox" checked={value === true} disabled={disabled} onChange={(e) => onChange(e.target.checked)} />;
  }
  if (schema.type === "object" && schema.properties) {
    const o = (value ?? {}) as Spec;
    return (
      <span className="nowrap">
        {Object.entries(schema.properties).map(([k, sub]) => (
          <span key={k} className="small">
            {k}{" "}
            <Input schema={sub} value={o[k]} disabled={disabled} onChange={(v) => onChange({ ...o, [k]: v })} />{" "}
          </span>
        ))}
      </span>
    );
  }
  if (schema.type === "string") {
    return (
      <input
        type="text"
        value={value === undefined || value === null ? "" : String(value)}
        disabled={disabled}
        style={{ width: "16em" }}
        onChange={(e) => onChange(e.target.value === "" ? null : e.target.value)}
      />
    );
  }
  return (
    <input
      type="number"
      value={value === undefined || value === null ? "" : String(value)}
      min={schema.minimum}
      max={schema.maximum}
      step={schema.type === "integer" ? 1 : "any"}
      disabled={disabled}
      style={{ width: "7em" }}
      onChange={(e) => onChange(e.target.value)}
    />
  );
}

// A button that asks for a typed confirmation first when the change disrupts the data.
export function GuardedButton({
  label,
  component,
  fields,
  busy,
  disabled,
  onRun,
}: {
  label: string;
  component: string;
  fields: string[];
  busy: boolean;
  disabled?: boolean;
  onRun: (confirm: string | undefined) => void;
}) {
  const [asking, setAsking] = useState(false);
  if (fields.length === 0) {
    return (
      <button type="button" disabled={busy || disabled} onClick={() => onRun(undefined)}>
        {label}
      </button>
    );
  }
  if (!asking) {
    return (
      <button type="button" disabled={busy || disabled} onClick={() => setAsking(true)}>
        {label}…
      </button>
    );
  }
  return (
    <span className="confirm">
      <span className="small">
        Changes {fields.join(", ")}: this disrupts the data.{" "}
      </span>
      <Confirm
        expected={component}
        label={label}
        busy={busy}
        onConfirm={() => {
          setAsking(false);
          onRun(component);
        }}
      />{" "}
      <button type="button" onClick={() => setAsking(false)}>
        Cancel
      </button>
    </span>
  );
}

export function phaseBadge(phase: string): ReactNode {
  const kind =
    phase === "running" || phase === "done"
      ? "ok"
      : phase === "night" || phase === "starting"
        ? "info"
        : phase === "stopped" || phase === "paused" || phase === "cancelled"
          ? "warn"
          : "bad";
  return <Badge kind={kind}>{phase}</Badge>;
}

export function heartbeat(i: LabInstance): ReactNode {
  if (i.age_s === null) return "–";
  const stale = i.age_s > 30;
  return <span className={stale ? "error" : ""}>{num(i.age_s, 0)} s ago</span>;
}

function pendingOf(c: LabComponent, i: LabInstance): ReactNode[] {
  const out: ReactNode[] = [];
  if (!i.in_sync) {
    out.push(
      <Badge key="gen" kind="warn">
        pending: generation {i.generation ?? c.generation} (observed {i.observed_generation})
      </Badge>,
    );
  }
  for (const [k, v] of Object.entries(i.pending ?? {})) {
    out.push(
      <Badge key={k} kind="warn">
        pending: {k} {show(v)} ({c.applies[k] ?? "later"})
      </Badge>,
    );
  }
  return out;
}

function StatusStrip({ components }: { components: LabComponent[] }) {
  return (
    <table>
      <thead>
        <tr>
          <th>Component</th>
          <th>Instance</th>
          <th>Phase</th>
          <th>Events/s</th>
          <th title="Consumers: high watermark − committed offset (the auditor: − position)">Lag</th>
          <th>Spec generation</th>
          <th>Observed</th>
          <th>Pending</th>
          <th>Heartbeat</th>
        </tr>
      </thead>
      <tbody>
        {components.flatMap((c) =>
          c.role === "spark"
            ? [
                <tr key={c.name}>
                  <td className="mono">{c.name}</td>
                  <td className="mono">{c.spark?.driver?.name ?? "–"}</td>
                  <td>{sparkBadge(c.spark)}</td>
                  <td>{num(c.spark?.progress?.queries?.bars_1m?.last?.input_rows_per_s, 1)}</td>
                  <td title="Spark keeps its offsets in the checkpoint: no group lag">–</td>
                  <td>{c.generation ?? "– (Git defaults)"}</td>
                  <td>{c.spark?.generation ?? "–"}</td>
                  <td>
                    {!c.spark?.running ? "–" : c.spark.in_sync ? <Badge kind="ok">in sync</Badge> : <Badge kind="warn">pending: next start</Badge>}
                  </td>
                  <td>–</td>
                </tr>,
              ]
            : c.instances.length === 0
            ? [
                <tr key={c.name}>
                  <td className="mono">{c.name}</td>
                  <td colSpan={8} className="muted">
                    no status yet
                  </td>
                </tr>,
              ]
            : c.instances.map((i) => (
                <tr key={`${c.name}/${i.instance}`}>
                  <td className="mono">{c.name}</td>
                  <td className="mono">{i.instance}</td>
                  <td>{phaseBadge(i.phase)}</td>
                  <td>{num(i.rates?.events_per_s, 1)}</td>
                  <td>{i.consumer ? num(i.consumer.lag) : "–"}</td>
                  <td>{i.generation ?? c.generation ?? "– (Git defaults)"}</td>
                  <td>{i.observed_generation}</td>
                  <td>{pendingOf(c, i).length > 0 ? pendingOf(c, i) : <Badge kind="ok">in sync</Badge>}</td>
                  <td>{heartbeat(i)}</td>
                </tr>
              )),
        )}
      </tbody>
    </table>
  );
}

function ComponentPanel({
  c,
  root,
  onDone,
  extra,
}: {
  c: LabComponent;
  root: JsonSchema;
  onDone: () => void;
  extra?: ReactNode;
}) {
  const admin = useIsAdmin();
  const a = useAction();
  const [draft, setDraft] = useState<Spec>({});
  const schema = deref(root, root.$defs?.[c.schema.def] ?? {});
  const props = Object.entries(schema.properties ?? {}).map(([k, s]) => [k, deref(root, s)] as const);
  const spec = c.control?.spec ?? {};
  // Components with instance keys show each instance below, not one status.
  const perInstance = c.instance_count > 0;
  const inst = perInstance ? undefined : c.instances[0];
  const running = (c.desired?.running ?? c.defaults.running) === true;

  const patch: Spec = {};
  const problems: Record<string, string> = {};
  for (const [k, s] of props) {
    if (!(k in draft)) continue;
    const v = draft[k] === null ? null : coerce(s, draft[k]);
    patch[k] = v;
    if (v !== null) {
      const p = problem(s, v);
      if (p) problems[k] = p;
    }
  }
  const changed = Object.keys(patch).length > 0;
  const valid = Object.keys(problems).length === 0;

  const run = (label: string, call: () => Promise<LabChange>) =>
    void a.run(async () => {
      const r = await call();
      setDraft({});
      onDone();
      const p = r.pending_until_next_day;
      const later =
        c.role === "spark"
          ? " It applies at the next start (Restart now)."
          : p.length > 0
            ? ` ${p.join(" and ")} ${p.length > 1 ? "apply" : "applies"} at the next simulated day.`
            : "";
      return `${label}: generation ${r.generation} written to ex11.lab.control.v1 (offset ${r.offset}).${later}`;
    });
  const path = `/lab/${encodeURIComponent(c.name)}`;
  const update = (p: Spec, confirm?: string) => run("Updated", () => send<LabChange>("PATCH", path, { spec: p, confirm }));

  return (
    <section>
      <h2>
        {c.title}{" "}
        {inst && phaseBadge(inst.phase)}
        {c.role === "spark" && sparkBadge(c.spark)}{" "}
        {admin && !perInstance && c.role !== "spark" && (
          <GuardedButton
            label={c.role === "consumer" ? (running ? "Pause" : "Resume") : running ? "Stop production" : "Start production"}
            component={c.name}
            fields={[]}
            busy={a.busy}
            onRun={() => update({ running: !running })}
          />
        )}
      </h2>
      {extra}
      {perInstance && <h3>Shared settings (key {c.name}; each instance's overrides win)</h3>}
      <p className="muted small">
        {c.role === "spark" ? "The console creates the SparkApplication from this spec at Start. " : ""}
        Spec: {c.control === null ? "no record (Git defaults)" : c.control.reset ? `reset to the Git defaults (tombstone, generation ${c.control.generation})` : `generation ${c.control.generation} by ${c.control.updated_by ?? "?"} at ${c.control.updated_at ?? "?"}`}
        {c.control && <> · offset {c.control.offset}</>}. Status:{" "}
        {perInstance ? (
          "per instance, above"
        ) : c.role === "spark" ? (
          "the SparkApplication's, below (Status = the spec it was started with)"
        ) : inst ? (
          <>
            {inst.instance}, observed generation {inst.observed_generation}, heartbeat {heartbeat(inst)}
            {inst.position && <>, simulated {inst.position.sim_date} {inst.position.sim_time?.slice(11, 19) ?? ""}</>}
            {inst.rates && <>, {num(inst.rates.events_per_s, 1)} events/s</>}
          </>
        ) : (
          "none yet"
        )}
        .
      </p>
      {inst?.message && <div className="error">{inst.message}</div>}
      {c.role === "consumer" && (
        <p className="muted small">
          Pause is not stop: a paused consumer calls <span className="mono">pause()</span> on its partitions and keeps them
          (no rebalance), so its lag grows until it resumes.
          {c.name === "lake-sink" && (
            <>
              {" "}
              What it wrote is on the <a href="#/lake">Lake</a> page.
            </>
          )}
          {c.name === "ch-sink" && (
            <>
              {" "}
              What it wrote is on the <a href="#/clickhouse">ClickHouse</a> page. Its poison records are only counted:
              lake-sink writes them to the DLQ.
            </>
          )}
        </p>
      )}
      {inst?.consumer && <ConsumerDetails cs={inst.consumer} />}
      {c.name === "auditor" && (
        <AuditorReportView admin={admin} busy={a.busy} onReset={() => update({ reset_view: microTime() })} />
      )}
      {c.desired_error && <div className="error">The spec is invalid: {c.desired_error}</div>}
      {pendingOf(c, inst ?? ({ in_sync: true } as LabInstance))}
      <table className="lab">
        <thead>
          <tr>
            <th>Field</th>
            <th>Spec (desired)</th>
            <th>{perInstance ? "Instances applying it" : "Status (applied)"}</th>
            <th>Git default</th>
            <th>Applies</th>
          </tr>
        </thead>
        <tbody>
          {props.map(([k, s]) => {
            const overridden = k in draft ? draft[k] !== null : k in spec;
            const value = k in draft ? (draft[k] === null ? c.defaults[k] : draft[k]) : (spec[k] ?? c.defaults[k]);
            const started = c.role === "spark" ? c.spark?.started_spec : undefined;
            const applied = perInstance ? undefined : started ? started[k] : inst?.effective[k];
            const differs = (inst !== undefined || started != null) && canonical(applied) !== canonical(c.desired?.[k]);
            const applying = perInstance
              ? c.instances.filter((i) => i.overrides?.reset !== false || !(k in (i.overrides?.spec ?? {}))).length
              : 0;
            return (
              <tr key={k} className={k in draft ? "edited" : ""}>
                <td title={s.description}>
                  {s.title ?? k} <span className="mono muted small">{k}</span>
                  {c.disruptive.includes(k) && (
                    <>
                      {" "}
                      <Badge kind="warn">confirm</Badge>
                    </>
                  )}
                </td>
                <td>
                  <Input schema={s} value={value} disabled={!admin} onChange={(v) => setDraft({ ...draft, [k]: v })} />{" "}
                  {overridden ? <Badge kind="info">override</Badge> : <span className="muted small">default</span>}
                  {admin && overridden && (
                    <button type="button" className="link" title="Back to the Git default" onClick={() => setDraft({ ...draft, [k]: null })}>
                      ↺
                    </button>
                  )}
                  {problems[k] && <span className="error small"> {problems[k]}</span>}
                </td>
                <td className={differs ? "mono pending" : "mono"}>
                  {perInstance ? `${applying} of ${c.instances.length}` : show(applied)}
                  {inst?.pending?.[k] !== undefined && <span className="small"> → {show(inst.pending[k])} ({c.applies[k] ?? "later"})</span>}
                </td>
                <td className="mono muted">{show(c.defaults[k])}</td>
                <td className="small">{c.applies[k] ?? "live"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {admin ? (
        <div className="toolbar">
          <GuardedButton
            label="Apply"
            component={c.name}
            fields={changed ? disrupts(c, patch) : []}
            busy={a.busy}
            disabled={!changed || !valid}
            onRun={(confirm) => update(patch, confirm)}
          />{" "}
          <button type="button" disabled={!changed || a.busy} onClick={() => setDraft({})}>
            Discard edits
          </button>
          <h3>Presets</h3>
          {c.presets.map((p) => (
            <div key={p.name} className="preset">
              <GuardedButton
                label={p.name}
                component={c.name}
                fields={disrupts(c, p.patch)}
                busy={a.busy}
                onRun={(confirm) =>
                  run(`Preset ${p.name}`, () =>
                    send<LabChange>("POST", `${path}/presets/${encodeURIComponent(p.name)}`, { confirm }),
                  )
                }
              />{" "}
              <span className="muted small">
                {p.description} ({show(p.patch).replace(/null/g, "default")})
              </span>
            </div>
          ))}
          <h3>Reset</h3>
          <GuardedButton
            label="Reset to the Git defaults"
            component={c.name}
            fields={disrupts(c, null)}
            busy={a.busy}
            disabled={c.control === null || c.control.reset}
            onRun={(confirm) => run("Reset", () => send<LabChange>("DELETE", path, { confirm }))}
          />{" "}
          <span className="muted small">writes a tombstone on key {c.name}: compaction keeps only it, and every field is the Git default</span>
          <Outcome result={a.result} />
        </div>
      ) : (
        <p className="muted">Read-only: changing the lab needs kafka-admin (group kafka-admins).</p>
      )}
    </section>
  );
}

// RFC 3339 with microseconds, the payloads' one time format.
export function microTime(): string {
  return new Date().toISOString().replace(/Z$/, "000Z");
}

export function ConsumerDetails({ cs }: { cs: ConsumerStatus }) {
  const t = cs.totals ?? {};
  return (
    <>
      <p className="small">
        {cs.group ? (
          <>
            Group <a href={href("groups", cs.group)} className="mono">{cs.group}</a>,{" "}
          </>
        ) : (
          "No group (assign), "
        )}
        protocol <span className="mono">{cs.protocol}</span>, lag {num(cs.lag)}{" "}
        {cs.paused && <Badge kind="warn">{cs.backpressure ? "paused by backpressure" : "paused"}</Badge>}
        {Object.keys(t).length > 0 && (
          <span className="muted">
            {" "}
            · {Object.entries(t).map(([k, v]) => `${k} ${num(v)}`).join(" · ")}
          </span>
        )}
      </p>
      {cs.partitions.length > 0 && (
        <table className="compact">
          <thead>
            <tr>
              <th>Topic/partition</th>
              <th>Position</th>
              <th>Committed</th>
              <th>High</th>
              <th>Lag</th>
              <th title="Records not uploaded yet: the batch closes at the first record of the next window or offset block">Open batch</th>
            </tr>
          </thead>
          <tbody>
            {cs.partitions.map((p) => (
              <tr key={`${p.topic}/${p.partition}`}>
                <td className="mono">
                  <a href={href("topics", p.topic, "partitions", p.partition)}>
                    {p.topic}/{p.partition}
                  </a>
                </td>
                <td>{p.position ?? "–"}</td>
                <td>{p.committed ?? "–"}</td>
                <td>{p.high ?? "–"}</td>
                <td>{num(p.lag)}</td>
                <td className="small">{p.batch_first === undefined ? "–" : `from ${p.batch_first}, ${num(p.batch_records)} records`}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </>
  );
}

function AuditorReportView({ admin, busy, onReset }: { admin: boolean; busy: boolean; onReset: () => void }) {
  const report = useApi<AuditReport>("/auditor/report", 5000);
  return (
    <Status state={report}>
      {(r) => (
        <>
          <p className="small">
            {r.clean ? <Badge kind="ok">clean</Badge> : <Badge kind="bad">loss, duplicates or broken bars</Badge>} View since{" "}
            {r.view.since}, from simulated day {r.view.sim_date ?? "–"} (started {r.view.day_start ?? "–"});{" "}
            {r.view.from_day_start} of {r.view.partitions} partitions still hold the day's start (elsewhere the first seq of a
            key is a baseline).{" "}
            {admin && (
              <button type="button" disabled={busy} onClick={onReset}>
                Reset the view to the start of the simulated day
              </button>
            )}
          </p>
          <table className="compact">
            <thead>
              <tr>
                <th>Topic</th>
                <th>Records</th>
                <th>Keys</th>
                <th title="Gaps not filled by a reordered record">Missing</th>
                <th>Duplicates</th>
                <th>Reordered</th>
                <th>Baselines</th>
                <th>Poison</th>
                <th>Bad bars</th>
                <th>Latency p50 / p99</th>
              </tr>
            </thead>
            <tbody>
              {Object.entries(r.topics).map(([t, v]) => (
                <tr key={t}>
                  <td className="mono">{t}</td>
                  <td>{num(v.records)}</td>
                  <td>{num(v.keys)}</td>
                  <td className={v.missing > 0 ? "error" : ""}>{num(v.missing)}</td>
                  <td className={v.duplicates > 0 ? "error" : ""}>{num(v.duplicates)}</td>
                  <td>{num(v.reordered)}</td>
                  <td>{num(v.baseline_keys)}</td>
                  <td>{num(v.poison)}</td>
                  <td className={v.bar_violations > 0 ? "error" : ""}>{num(v.bar_violations)}</td>
                  <td>
                    ≤ {num(v.latency.p50_s, 2)} s / ≤ {num(v.latency.p99_s, 2)} s
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {r.recent.length > 0 && (
            <details>
              <summary className="small">Last {r.recent.length} anomalies</summary>
              <table className="compact">
                <tbody>
                  {r.recent.map((x, i) => (
                    <tr key={i} className="small">
                      <td>{x.kind}</td>
                      <td className="mono">
                        {x.topic}/{x.partition}@{x.offset}
                      </td>
                      <td className="mono">{x.key}</td>
                      <td>{x.detail}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </details>
          )}
        </>
      )}
    </Status>
  );
}

function Platform({ p }: { p: LabView["platform"] }) {
  const yes = (v: boolean | null, on = "on", off = "off") =>
    v === null ? <span className="muted">unknown</span> : <Badge kind={v ? "ok" : "info"}>{v ? on : off}</Badge>;
  return (
    <section>
      <h2>Platform (read-only)</h2>
      <dl className="facts">
        <dt>Cruise Control</dt>
        <dd>
          {yes(p.cruise_control.enabled)} <span className="muted small">switched by {p.cruise_control.switch}</span>
        </dd>
        <dt>Kafka Exporter</dt>
        <dd>
          {yes(p.kafka_exporter.configured, "configured", "not configured")}{" "}
          {p.kafka_exporter.series > 0 ? "reporting to Prometheus" : "no series in Prometheus"}
        </dd>
        <dt>Metrics reporter</dt>
        <dd>
          <span className="mono">{p.metrics_reporter.type ?? "–"}</span>, {p.metrics_reporter.brokers_reporting} brokers reporting
        </dd>
        <dt>Prometheus</dt>
        <dd>{yes(p.prometheus, "connected", "not configured")}</dd>
        <dt>Lab consumers scraped</dt>
        <dd>
          {p.scrapes.length === 0 ? (
            <span className="muted">none (PodMonitor ex11-lab)</span>
          ) : (
            p.scrapes.map((x) => (
              <Badge key={x.pod} kind={x.up ? "ok" : "bad"}>
                {x.pod} {x.up ? "up" : "down"}
              </Badge>
            ))
          )}
        </dd>
      </dl>
    </section>
  );
}

export function Lab() {
  const lab = useApi<LabView>("/lab", 2000);
  const schema = useApi<SchemaView>("/schemas/control.v1");
  return (
    <>
      <h1>Lab</h1>
      <p className="muted">
        Desired state goes to the compacted <span className="mono">ex11.lab.control.v1</span> (one key per component,
        each change a new <i>generation</i>); components report what they applied to{" "}
        <span className="mono">ex11.lab.state.v1</span>. Both survive pod restarts: everyone re-reads them from the
        start. Every change is in the <a href={href("topics", AUDIT_TOPIC, "messages")}>audit trail</a> and marked on the
        timeline. The Spark bars stream starts and stops here, and a reconcile run compares its bars with a batch job's.
      </p>
      <Status state={lab}>
        {(v) => (
          <>
            {!v.loaded && <div className="muted">Reading the control and state topics…</div>}
            <StatusStrip components={v.components} />
            <Status state={schema}>
              {(sv) =>
                v.components.map((c) => (
                  <Fragment key={c.name}>
                    <ComponentPanel
                      c={c}
                      root={sv.schema as JsonSchema}
                      onDone={lab.reload}
                      extra={
                        c.instance_count > 0 ? (
                          <LabConsumers c={c} onDone={lab.reload} />
                        ) : c.role === "spark" ? (
                          <SparkPanel c={c} onDone={lab.reload} />
                        ) : undefined
                      }
                    />
                    {c.name === "market-sim" && <Runs runs={v.runs} root={sv.schema as JsonSchema} onDone={lab.reload} />}
                  </Fragment>
                ))
              }
            </Status>
            <ReconcilePanel />
            <TimelinePanel />
            <Brokers />
            <Platform p={v.platform} />
          </>
        )}
      </Status>
    </>
  );
}
