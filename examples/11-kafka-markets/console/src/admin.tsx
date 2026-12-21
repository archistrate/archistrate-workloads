// The Cluster area's admin actions (K.3a): shown only to kafka-admin. The BFF
// checks the role, the scratch rules and the typed confirmation again, and
// writes every attempt to the audit topic.
import type { FormEvent, ReactNode } from "react";
import { createContext, useContext, useState } from "react";
import type { ResetPlan, ScratchInfo, TopicDetail, User } from "./api.ts";
import { get, send } from "./api.ts";
import { Badge, Field } from "./components.tsx";
import { bytes, num } from "./format.ts";
import { useApi } from "./hooks.ts";
import { href, hrefQuery, queryString } from "./router.ts";

export const AUDIT_TOPIC = "ex11.lab.audit.v1";
const SCRATCH_PREFIX = "ex11.scratch.";
const MIB = 1 << 20;

export const MeContext = createContext<User | null>(null);

export function useIsAdmin(): boolean {
  return useContext(MeContext)?.admin === true;
}

export type Result = { kind: "ok" | "error"; text: ReactNode } | null;

export function useAction() {
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<Result>(null);
  const run = async (action: () => Promise<ReactNode>) => {
    setBusy(true);
    setResult(null);
    try {
      setResult({ kind: "ok", text: await action() });
    } catch (e) {
      setResult({ kind: "error", text: e instanceof Error ? e.message : String(e) });
    } finally {
      setBusy(false);
    }
  };
  return { busy, result, run };
}

export function Outcome({ result }: { result: Result }) {
  if (result === null) return null;
  return <div className={result.kind === "ok" ? "outcome ok" : "outcome error"}>{result.text}</div>;
}

// A typed confirmation: the button arms once `expected` is typed exactly.
export function Confirm({
  expected,
  label,
  busy,
  onConfirm,
}: {
  expected: string;
  label: string;
  busy: boolean;
  onConfirm: () => void;
}) {
  const [typed, setTyped] = useState("");
  return (
    <>
      <Field label={`Type ${expected} to confirm`}>
        <input className="mono" value={typed} onChange={(e) => setTyped(e.target.value)} size={Math.min(48, expected.length + 2)} />
      </Field>
      <button type="button" className="danger" disabled={busy || typed !== expected} onClick={onConfirm}>
        {label}
      </button>
    </>
  );
}

function AdminSection({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="admin">
      <h2>
        {title} <Badge kind="warn">kafka-admin</Badge>
      </h2>
      {children}
    </section>
  );
}

function Budget({ info, adding }: { info: ScratchInfo; adding?: number }) {
  return (
    <p className="muted small">
      Scratch budget: {bytes(info.used_bytes)} of {bytes(info.budget_bytes)} per broker in use (Σ partitions ×
      retention.bytes over {info.topics.length} scratch topic{info.topics.length === 1 ? "" : "s"}; each partition's
      active segment, up to {bytes(info.segment_bytes)}, comes on top)
      {adding !== undefined && <>. This adds {bytes(adding)}.</>}
    </p>
  );
}

// ---- Topics page: create a scratch topic

export function CreateTopic({ onDone }: { onDone: () => void }) {
  const admin = useIsAdmin();
  const info = useApi<ScratchInfo>("/scratch");
  const [suffix, setSuffix] = useState("");
  const [partitions, setPartitions] = useState("3");
  const [retentionMib, setRetentionMib] = useState("8");
  const [retentionHours, setRetentionHours] = useState("");
  const [cleanup, setCleanup] = useState("delete");
  const [minIsr, setMinIsr] = useState("2");
  const a = useAction();
  if (!admin || info.data === null) return null;
  const i = info.data;
  const name = `${SCRATCH_PREFIX}${suffix}`;
  const adding = (Number(partitions) || 0) * (Number(retentionMib) || 0) * MIB;
  const submit = (e: FormEvent) => {
    e.preventDefault();
    const configs: Record<string, string> = {
      "cleanup.policy": cleanup,
      "retention.bytes": String(Math.round(Number(retentionMib) * MIB)),
      "min.insync.replicas": minIsr,
    };
    if (retentionHours.trim() !== "") configs["retention.ms"] = String(Math.round(Number(retentionHours) * 3_600_000));
    void a.run(async () => {
      await send("POST", "/topics", { name, partitions: Number(partitions), configs });
      onDone();
      info.reload();
      return (
        <>
          Created <a href={href("topics", name)}>{name}</a>.
        </>
      );
    });
  };
  return (
    <AdminSection title="Create a scratch topic">
      <p className="muted">
        Console-created topics live under <span className="mono">{i.prefix}</span>: the console's Kafka identity has
        Create, Alter and AlterConfigs there only, so GitOps topics stay read-only at the broker. RF{" "}
        {i.replication_factor}, {bytes(i.segment_bytes)} segments, zstd.
      </p>
      <form className="toolbar" onSubmit={submit}>
        <Field label="Name">
          <span className="mono">
            {i.prefix}
            <input value={suffix} onChange={(e) => setSuffix(e.target.value)} placeholder="my-test" size={20} required />
          </span>
        </Field>
        <Field label={`Partitions (1–${i.max_partitions})`}>
          <input type="number" min={1} max={i.max_partitions} value={partitions} onChange={(e) => setPartitions(e.target.value)} />
        </Field>
        <Field label={`retention.bytes per partition, MiB (${i.retention_bytes.min / MIB}–${i.retention_bytes.max / MIB})`}>
          <input
            type="number"
            min={i.retention_bytes.min / MIB}
            max={i.retention_bytes.max / MIB}
            value={retentionMib}
            onChange={(e) => setRetentionMib(e.target.value)}
          />
        </Field>
        <Field label="retention.ms, hours (blank: broker default)">
          <input value={retentionHours} onChange={(e) => setRetentionHours(e.target.value)} size={6} />
        </Field>
        <Field label="cleanup.policy">
          <select value={cleanup} onChange={(e) => setCleanup(e.target.value)}>
            <option value="delete">delete</option>
            <option value="compact,delete">compact,delete</option>
          </select>
        </Field>
        <Field label="min.insync.replicas">
          <select value={minIsr} onChange={(e) => setMinIsr(e.target.value)}>
            {[1, 2, 3].map((v) => (
              <option key={v}>{v}</option>
            ))}
          </select>
        </Field>
        <button type="submit" disabled={a.busy || suffix === ""}>
          Create
        </button>
      </form>
      <Budget info={i} adding={adding} />
      <Outcome result={a.result} />
    </AdminSection>
  );
}

// ---- Topic page

function AlterConfigs({ t, onDone }: { t: TopicDetail; onDone: () => void }) {
  const info = useApi<ScratchInfo>("/scratch");
  const current = (k: string) => t.configs.find((c) => c.name === k)?.value ?? "";
  const [values, setValues] = useState<Record<string, string>>({});
  const a = useAction();
  const editable = info.data?.editable ?? [];
  const changed = Object.fromEntries(Object.entries(values).filter(([k, v]) => v.trim() !== "" && v !== current(k)));
  const submit = (e: FormEvent) => {
    e.preventDefault();
    void a.run(async () => {
      const r = await send<{ before: Record<string, string>; after: Record<string, string> }>(
        "PATCH",
        `/topics/${encodeURIComponent(t.name)}/configs`,
        { configs: changed },
      );
      setValues({});
      onDone();
      return `Changed ${Object.entries(r.after)
        .map(([k, v]) => `${k}: ${r.before[k] ?? "default"} → ${v}`)
        .join(", ")}.`;
    });
  };
  return (
    <>
      <h3>Alter configs</h3>
      <p className="muted small">
        Kafka's AlterConfigs replaces all of a topic's overrides at once, so the BFF sends the current ones with your
        changes merged in. retention.bytes is per partition and stays capped (scratch budget).
      </p>
      <form className="toolbar" onSubmit={submit}>
        {editable.map((k) => (
          <Field key={k} label={`${k} (now ${current(k) || "–"})`}>
            <input className="mono" value={values[k] ?? ""} onChange={(e) => setValues({ ...values, [k]: e.target.value })} size={14} />
          </Field>
        ))}
        <button type="submit" disabled={a.busy || Object.keys(changed).length === 0}>
          Apply
        </button>
      </form>
      {info.data && <Budget info={info.data} />}
      <Outcome result={a.result} />
    </>
  );
}

function AddPartitions({ t, onDone }: { t: TopicDetail; onDone: () => void }) {
  const n = t.partitions.length;
  const [count, setCount] = useState(String(n + 1));
  const a = useAction();
  const confirm = () =>
    void a.run(async () => {
      const r = await send<{ warning: string }>("POST", `/topics/${encodeURIComponent(t.name)}/partitions`, {
        count: Number(count),
        confirm: t.name,
      });
      onDone();
      return `Now ${count} partitions. ${r.warning}.`;
    });
  return (
    <>
      <h3>Add partitions</h3>
      <p className="muted small">
        <Badge kind="warn">keys move</Badge> The producer's partitioner is murmur2(key) mod partitions: with more
        partitions most keys map elsewhere, so a key's new records land on another partition than its old ones and
        per-key order across the change is lost. Kafka never removes partitions.
      </p>
      <form className="toolbar" onSubmit={(e) => e.preventDefault()}>
        <Field label={`New count (${n + 1}–12)`}>
          <input type="number" min={n + 1} max={12} value={count} onChange={(e) => setCount(e.target.value)} />
        </Field>
        <Confirm expected={t.name} label="Add partitions" busy={a.busy} onConfirm={confirm} />
      </form>
      <Outcome result={a.result} />
    </>
  );
}

function Produce({ t, onDone }: { t: TopicDetail; onDone: () => void }) {
  const [key, setKey] = useState("");
  const [value, setValue] = useState('{"hello": "kafka"}');
  const [partition, setPartition] = useState("");
  const [tombstone, setTombstone] = useState(false);
  const a = useAction();
  const submit = (e: FormEvent) => {
    e.preventDefault();
    void a.run(async () => {
      const r = await send<{ partition: number; offset: number }>("POST", `/topics/${encodeURIComponent(t.name)}/produce`, {
        key: key === "" ? null : key,
        value: tombstone ? null : value,
        partition: partition === "" ? null : Number(partition),
      });
      onDone();
      return (
        <>
          Written to partition {r.partition} at offset{" "}
          <a href={hrefQuery(["topics", t.name, "messages"], { partition: r.partition, offset: r.offset })}>{num(r.offset)}</a>
          {partition === "" && key !== "" && " (murmur2 of the key chose the partition)"}.
        </>
      );
    });
  };
  return (
    <>
      <h3>Produce a message</h3>
      <form className="toolbar" onSubmit={submit}>
        <Field label="Key (blank: null)">
          <input className="mono" value={key} onChange={(e) => setKey(e.target.value)} size={16} />
        </Field>
        <Field label="Partition (blank: by key)">
          <input value={partition} onChange={(e) => setPartition(e.target.value)} size={4} />
        </Field>
        <Field label="Value">
          <textarea className="mono" value={value} onChange={(e) => setValue(e.target.value)} rows={2} cols={50} disabled={tombstone} />
        </Field>
        <label>
          <input type="checkbox" checked={tombstone} onChange={(e) => setTombstone(e.target.checked)} /> tombstone (null value)
        </label>
        <button type="submit" disabled={a.busy}>
          Produce
        </button>
      </form>
      <Outcome result={a.result} />
    </>
  );
}

function DeleteTopic({ t }: { t: TopicDetail }) {
  const a = useAction();
  const confirm = () =>
    void a.run(async () => {
      await send("DELETE", `/topics/${encodeURIComponent(t.name)}`, { confirm: t.name });
      window.location.hash = href("topics");
      return `Deleted ${t.name}.`;
    });
  return (
    <>
      <h3>Delete the topic</h3>
      <form className="toolbar" onSubmit={(e) => e.preventDefault()}>
        <Confirm expected={t.name} label="Delete topic" busy={a.busy} onConfirm={confirm} />
      </form>
      <Outcome result={a.result} />
    </>
  );
}

interface DeleteResult {
  before: { partition: number; log_start_offset: number; before_offset: number }[];
  after: { partition: number; log_start_offset: number }[];
}

function DeleteRecords({ t, onDone }: { t: TopicDetail; onDone: () => void }) {
  const [partition, setPartition] = useState("0");
  const [offset, setOffset] = useState("");
  const a = useAction();
  const parts = partition === "all" ? t.partitions.map((p) => p.id) : [Number(partition)];
  const confirm = () =>
    void a.run(async () => {
      const r = await send<DeleteResult>("POST", `/topics/${encodeURIComponent(t.name)}/delete-records`, {
        confirm: t.name,
        partitions: parts.map((p) => ({ partition: p, offset: offset === "" ? null : Number(offset) })),
      });
      onDone();
      const was = new Map(r.before.map((b) => [b.partition, b.log_start_offset]));
      return `Log start offset: ${r.after
        .map((x) => `partition ${x.partition} ${num(was.get(x.partition))} → ${num(x.log_start_offset)}`)
        .join(", ")}.`;
    });
  return (
    <AdminSection title="Delete records before an offset">
      <p className="muted small">
        DeleteRecords is Kafka's "truncate from the front": the log start offset moves to the given offset, and the
        records before it are gone. A consumer whose position is behind it gets OFFSET_OUT_OF_RANGE and falls back to{" "}
        <span className="mono">auto.offset.reset</span>. Works on any <span className="mono">ex11.*</span> topic but
        the audit trail; compacted topics refuse it (POLICY_VIOLATION).
      </p>
      <form className="toolbar" onSubmit={(e) => e.preventDefault()}>
        <Field label="Partition">
          <select value={partition} onChange={(e) => setPartition(e.target.value)}>
            {t.partitions.map((p) => (
              <option key={p.id} value={p.id}>
                {p.id} (log {num(p.log_start_offset)}–{num(p.log_end_offset)})
              </option>
            ))}
            <option value="all">all</option>
          </select>
        </Field>
        <Field label="Before offset (blank: the log end, i.e. all)">
          <input value={offset} onChange={(e) => setOffset(e.target.value)} size={10} />
        </Field>
        <Confirm expected={t.name} label="Delete records" busy={a.busy} onConfirm={confirm} />
      </form>
      <Outcome result={a.result} />
    </AdminSection>
  );
}

export function TopicAdmin({ t, onDone }: { t: TopicDetail; onDone: () => void }) {
  if (!useIsAdmin()) return null;
  const structural = t.name.startsWith(SCRATCH_PREFIX) && t.gitops === null;
  return (
    <>
      {structural && (
        <AdminSection title="Scratch topic">
          <AlterConfigs t={t} onDone={onDone} />
          <AddPartitions t={t} onDone={onDone} />
          <Produce t={t} onDone={onDone} />
          <DeleteTopic t={t} />
        </AdminSection>
      )}
      {t.name !== AUDIT_TOPIC && <DeleteRecords t={t} onDone={onDone} />}
    </>
  );
}

// ---- Group page: reset offsets

export function ResetOffsets({ id, topics, onDone }: { id: string; topics: string[]; onDone: () => void }) {
  const [topic, setTopic] = useState(topics[0] ?? "");
  const [partition, setPartition] = useState("");
  const [to, setTo] = useState("earliest");
  const [timestamp, setTimestamp] = useState(() => new Date(Date.now() - 3_600_000).toISOString());
  const [offset, setOffset] = useState("0");
  const [plan, setPlan] = useState<ResetPlan | null>(null);
  const a = useAction();
  if (!useIsAdmin()) return null;
  const query = {
    topic,
    to,
    partition,
    timestamp: to === "timestamp" ? timestamp : "",
    offset: to === "offset" ? offset : "",
  };
  const preview = (e: FormEvent) => {
    e.preventDefault();
    void a.run(async () => {
      setPlan(await get<ResetPlan>(`/groups/${encodeURIComponent(id)}/reset-offsets${queryString(query)}`));
      return "Preview below: nothing changed yet.";
    });
  };
  const apply = () =>
    void a.run(async () => {
      await send("POST", `/groups/${encodeURIComponent(id)}/reset-offsets`, {
        topic,
        to,
        partition: partition === "" ? null : Number(partition),
        timestamp: to === "timestamp" ? timestamp : null,
        offset: to === "offset" ? Number(offset) : null,
        confirm: id,
      });
      setPlan(null);
      onDone();
      return "Offsets committed: the group's consumers start from them when they join.";
    });
  return (
    <AdminSection title="Reset offsets">
      <p className="muted small">
        Commits new offsets for the group, like <span className="mono">kafka-consumer-groups --reset-offsets</span>.
        Only while the group is empty: a live member would overwrite them at its next commit. Offsets outside the log are
        clamped to its start or end.
      </p>
      <form className="toolbar" onSubmit={preview}>
        <Field label="Topic">
          <input className="mono" list="reset-topics" value={topic} onChange={(e) => setTopic(e.target.value)} size={28} />
          <datalist id="reset-topics">
            {topics.map((x) => (
              <option key={x} value={x} />
            ))}
          </datalist>
        </Field>
        <Field label="Partition (blank: all)">
          <input value={partition} onChange={(e) => setPartition(e.target.value)} size={4} />
        </Field>
        <Field label="To">
          <select value={to} onChange={(e) => setTo(e.target.value)}>
            <option value="earliest">earliest</option>
            <option value="latest">latest</option>
            <option value="timestamp">timestamp</option>
            <option value="offset">offset</option>
          </select>
        </Field>
        {to === "timestamp" && (
          <Field label="Time (RFC 3339 or epoch ms)">
            <input className="mono" value={timestamp} onChange={(e) => setTimestamp(e.target.value)} size={26} />
          </Field>
        )}
        {to === "offset" && (
          <Field label="Offset">
            <input value={offset} onChange={(e) => setOffset(e.target.value)} size={10} />
          </Field>
        )}
        <button type="submit" disabled={a.busy || topic === ""}>
          Preview
        </button>
      </form>
      {plan !== null && (
        <>
          <table className="compact">
            <thead>
              <tr>
                <th>Partition</th>
                <th>Committed</th>
                <th>Log start</th>
                <th>Log end</th>
                <th>New offset</th>
              </tr>
            </thead>
            <tbody>
              {plan.partitions.map((r) => (
                <tr key={r.partition}>
                  <td>{r.partition}</td>
                  <td>{r.committed === null ? <span className="muted">none</span> : num(r.committed)}</td>
                  <td>{num(r.log_start)}</td>
                  <td>{num(r.log_end)}</td>
                  <td>
                    <b>{num(r.to)}</b> {r.clamped && <Badge kind="warn">clamped</Badge>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {plan.empty ? (
            <form className="toolbar" onSubmit={(e) => e.preventDefault()}>
              <Confirm expected={id} label="Reset offsets" busy={a.busy} onConfirm={apply} />
            </form>
          ) : (
            <p className="error">
              The group is {plan.state} with {plan.members.length} member(s) ({plan.members.join(", ") || "–"}): stop its
              consumers first.
            </p>
          )}
        </>
      )}
      <Outcome result={a.result} />
    </AdminSection>
  );
}
