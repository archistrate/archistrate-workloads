import type { FormEvent, ReactNode } from "react";
import { useEffect, useRef, useState } from "react";
import type { Browse, Decoded, KafkaRecord } from "./api.ts";
import { streamEvents } from "./api.ts";
import { Badge, Status } from "./components.tsx";
import { num } from "./format.ts";
import { useApi } from "./hooks.ts";
import { href, hrefQuery, queryString } from "./router.ts";

// ---- records

function decodedText(d: Decoded | null, pretty = false): string {
  if (d === null) return "null";
  if (d.encoding === "json") return JSON.stringify(d.data, null, pretty ? 2 : undefined);
  if (d.encoding === "base64") return `base64:${d.data}`;
  return d.data;
}

function clip(s: string, n: number): string {
  return s.length > n ? `${s.slice(0, n)}…` : s;
}

function time(ms: number | null): string {
  return ms === null ? "–" : new Date(ms).toISOString().replace("T", " ").replace("Z", "");
}

function SchemaBadge({ r }: { r: KafkaRecord }) {
  if (r.schema === null) return null;
  return r.schema_error === null ? (
    <Badge kind="ok">{r.schema}</Badge>
  ) : (
    <Badge kind="bad">not {r.schema}</Badge>
  );
}

function RecordRows({ r, topic }: { r: KafkaRecord; topic: string }) {
  const [open, setOpen] = useState(false);
  const key = r.key === null ? null : decodedText(r.key);
  return (
    <>
      <tr className="clickable" onClick={() => setOpen(!open)}>
        <td>{r.partition}</td>
        <td>{num(r.offset)}</td>
        <td className="mono nowrap" title={r.timestamp_type ?? ""}>
          {time(r.timestamp)}
        </td>
        <td className="mono">
          {key === null ? (
            <span className="muted">null</span>
          ) : (
            <a
              href={hrefQuery(["topics", topic, "messages"], { key })}
              onClick={(e) => e.stopPropagation()}
              title="all records with this key"
            >
              {clip(key, 24)}
            </a>
          )}
        </td>
        <td className="mono">{clip(decodedText(r.value), 140)}</td>
        <td>
          <SchemaBadge r={r} />
        </td>
      </tr>
      {open && (
        <tr>
          <td colSpan={6}>
            <dl className="facts">
              <dt>Timestamp</dt>
              <dd>
                {time(r.timestamp)} ({r.timestamp_type ?? "none"}
                {r.timestamp_type === "create" ? ": the producer's time, here the ingest time" : ""})
              </dd>
              <dt>Size</dt>
              <dd>
                {num(r.value_bytes)} bytes{r.truncated ? " (truncated for display)" : ""}
              </dd>
              {r.schema_error !== null && (
                <>
                  <dt>Schema</dt>
                  <dd className="error">{r.schema_error}</dd>
                </>
              )}
              <dt>Headers</dt>
              <dd>
                {r.headers.length === 0
                  ? "none"
                  : r.headers.map((h) => (
                      <div key={h.key} className="mono">
                        {h.key}: {h.value ?? "null"}
                      </div>
                    ))}
              </dd>
            </dl>
            <pre className="yaml">{decodedText(r.value, true)}</pre>
          </td>
        </tr>
      )}
    </>
  );
}

function RecordTable({ records, topic }: { records: KafkaRecord[]; topic: string }) {
  return (
    <table>
      <thead>
        <tr>
          <th>Partition</th>
          <th>Offset</th>
          <th>Timestamp (UTC)</th>
          <th>Key</th>
          <th>Value</th>
          <th>Schema</th>
        </tr>
      </thead>
      <tbody>
        {records.map((r) => (
          <RecordRows key={`${r.partition}/${r.offset}`} r={r} topic={topic} />
        ))}
      </tbody>
    </table>
  );
}

// ---- message browser

interface Form {
  partition: string;
  start: "newest" | "offset" | "timestamp";
  offset: string;
  timestamp: string;
  key: string;
  filter: string;
  limit: string;
  isolation: string;
}

// An ISO time as the value of a datetime-local input (local time, seconds).
function localInput(iso: string | null): string {
  if (!iso) return "";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "";
  return new Date(d.getTime() - d.getTimezoneOffset() * 60_000).toISOString().slice(0, 19);
}

function formOf(q: URLSearchParams): Form {
  const start = q.get("offset") !== null ? "offset" : q.get("timestamp") !== null ? "timestamp" : "newest";
  return {
    partition: q.get("partition") ?? "",
    start,
    offset: q.get("offset") ?? "",
    timestamp: localInput(q.get("timestamp")),
    key: q.get("key") ?? "",
    filter: q.get("filter") ?? "",
    limit: q.get("limit") ?? "",
    isolation: q.get("isolation") ?? "",
  };
}

function queryOf(f: Form) {
  return {
    partition: f.key ? "" : f.partition,
    offset: f.start === "offset" ? f.offset : "",
    timestamp: f.start === "timestamp" && f.timestamp ? new Date(f.timestamp).toISOString() : "",
    key: f.key,
    filter: f.filter,
    limit: f.limit,
    isolation: f.isolation,
  };
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label className="field">
      <span>{label}</span>
      {children}
    </label>
  );
}

export function Messages({ topic, query }: { topic: string; query: URLSearchParams }) {
  const [form, setForm] = useState<Form>(() => formOf(query));
  const qs = query.toString();
  useEffect(() => setForm(formOf(new URLSearchParams(qs))), [qs]);
  const state = useApi<Browse>(`/topics/${encodeURIComponent(topic)}/messages${qs ? `?${qs}` : ""}`);
  const set = (k: keyof Form) => (e: { target: { value: string } }) => setForm({ ...form, [k]: e.target.value });
  const submit = (e: FormEvent) => {
    e.preventDefault();
    window.location.hash = hrefQuery(["topics", topic, "messages"], queryOf(form));
  };
  return (
    <>
      <p className="crumbs">
        <a href={href("topics")}>Topics</a> / <a href={href("topics", topic)}>{topic}</a> / messages
      </p>
      <h1>
        Messages <span className="mono">{topic}</span>{" "}
        <a className="small" href={hrefQuery(["topics", topic, "tail"], { partition: form.key ? "" : form.partition })}>
          live tail →
        </a>
      </h1>
      <form className="toolbar" onSubmit={submit}>
        <Field label="Partition">
          <input value={form.partition} onChange={set("partition")} placeholder="all" size={4} disabled={!!form.key} />
        </Field>
        <Field label="From">
          <select value={form.start} onChange={set("start")}>
            <option value="newest">newest</option>
            <option value="offset">offset</option>
            <option value="timestamp">time</option>
          </select>
        </Field>
        {form.start === "offset" && (
          <Field label="Offset">
            <input value={form.offset} onChange={set("offset")} size={10} />
          </Field>
        )}
        {form.start === "timestamp" && (
          <Field label="Time (local)">
            <input type="datetime-local" step="1" value={form.timestamp} onChange={set("timestamp")} />
          </Field>
        )}
        <Field label="Key">
          <input value={form.key} onChange={set("key")} placeholder="security_id" size={16} />
        </Field>
        <Field label="Filter">
          <input value={form.filter} onChange={set("filter")} placeholder="text or /field=value" size={22} />
        </Field>
        <Field label="Limit">
          <input value={form.limit} onChange={set("limit")} placeholder="50" size={4} />
        </Field>
        <Field label="Isolation">
          <select value={form.isolation} onChange={set("isolation")}>
            <option value="">read_committed</option>
            <option value="uncommitted">read_uncommitted</option>
          </select>
        </Field>
        <button type="submit">Read</button>
      </form>
      <Status state={state}>{(b) => <BrowseResult b={b} />}</Status>
    </>
  );
}

function BrowseResult({ b }: { b: Browse }) {
  const single = b.ranges.length === 1 ? b.ranges[0] : undefined;
  const base = {
    key: b.key ?? "",
    filter: b.filter ?? "",
    limit: b.limit === 50 ? "" : b.limit,
    isolation: b.read_committed ? "" : "uncommitted",
  };
  const page = (offset: number) =>
    hrefQuery(["topics", b.topic, "messages"], {
      ...base,
      partition: b.key ? "" : single?.partition,
      offset,
    });
  return (
    <>
      <p className="muted">
        {b.key !== null && (
          <>
            Kafka has no key index: key <span className="mono">{b.key}</span> hashes (murmur2, as Java producers do)
            to partition <b>{b.key_partition}</b> of {b.partitions}, so only that partition is read.{" "}
          </>
        )}
        Read {num(b.scanned)} records (at most {num(b.scan_limit)}), {b.records.length} shown
        {b.filter !== null ? ` matching ${b.filter}` : ""}; {b.read_committed ? "read_committed" : "read_uncommitted"}.
        {b.incomplete && (
          <>
            {" "}
            <Badge kind="warn">incomplete</Badge> the scan limit or the 10 s deadline stopped the read.
          </>
        )}
      </p>
      <table className="compact">
        <thead>
          <tr>
            <th>Partition</th>
            <th>Log start</th>
            <th>Log end</th>
            <th>Read from</th>
            <th>Next</th>
          </tr>
        </thead>
        <tbody>
          {b.ranges.map((r) => (
            <tr key={r.partition}>
              <td>
                <a href={href("topics", b.topic, "partitions", r.partition)}>{r.partition}</a>
              </td>
              <td>{num(r.log_start)}</td>
              <td>{num(r.log_end)}</td>
              <td>{num(r.start)}</td>
              <td>{num(r.next)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {single && (
        <p>
          {single.start > single.log_start && (
            <a href={page(Math.max(single.log_start, single.start - b.limit))}>← older</a>
          )}{" "}
          {single.next < single.log_end && <a href={page(single.next)}>newer →</a>}
        </p>
      )}
      <RecordTable records={b.records} topic={b.topic} />
    </>
  );
}

// ---- live tail

const SHOWN = 500;

interface TailStats {
  received: number;
  dropped: number;
}

export function Tail({ topic, query }: { topic: string; query: URLSearchParams }) {
  const [partition, setPartition] = useState(query.get("partition") ?? "");
  const [back, setBack] = useState("");
  const [filter, setFilter] = useState("");
  const [records, setRecords] = useState<KafkaRecord[]>([]);
  const [stats, setStats] = useState<TailStats>({ received: 0, dropped: 0 });
  const [status, setStatus] = useState<string>("stopped");
  const abort = useRef<AbortController | null>(null);

  const abortTail = () => {
    abort.current?.abort();
    abort.current = null;
  };
  const stop = () => {
    abortTail();
    setStatus("stopped");
  };
  useEffect(() => abortTail, []);

  const start = () => {
    abortTail();
    const controller = new AbortController();
    abort.current = controller;
    setRecords([]);
    setStats({ received: 0, dropped: 0 });
    setStatus("connecting…");
    const path = `/tail/${encodeURIComponent(topic)}${queryString({ partition, back, filter })}`;
    streamEvents(path, controller.signal, (event, data) => {
      const d = data as { records?: KafkaRecord[]; received?: number; dropped?: number; reason?: string; error?: string };
      if (event === "start") setStatus("live");
      if (event === "records" && d.records) {
        const batch = d.records;
        setRecords((rs) => [...batch.slice().reverse(), ...rs].slice(0, SHOWN));
      }
      if (d.received !== undefined && d.dropped !== undefined) setStats({ received: d.received, dropped: d.dropped });
      if (event === "end") setStatus(`ended: ${d.reason ?? ""}`);
      if (event === "error") setStatus(`error: ${d.error ?? ""}`);
    })
      .then(() => setStatus((s) => (s === "live" ? "ended" : s)))
      .catch((e: unknown) => {
        if (!controller.signal.aborted) setStatus(`error: ${e instanceof Error ? e.message : String(e)}`);
      })
      .finally(() => {
        if (controller.signal.aborted) setStatus("stopped");
      });
  };

  const live = abort.current !== null && (status === "live" || status.startsWith("connecting"));
  return (
    <>
      <p className="crumbs">
        <a href={href("topics")}>Topics</a> / <a href={href("topics", topic)}>{topic}</a> / live tail
      </p>
      <h1>
        Live tail <span className="mono">{topic}</span>{" "}
        <a className="small" href={hrefQuery(["topics", topic, "messages"], { partition })}>
          messages →
        </a>
      </h1>
      <p className="muted">
        The console reads with <span className="mono">assign()</span> and no consumer group, so a tail never moves
        anyone's offsets. The server buffers at most 1,000 records per tail and drops the oldest when this page falls
        behind; it shows the newest {SHOWN}. At most 3 tails per user, 15 minutes each.
      </p>
      <form
        className="toolbar"
        onSubmit={(e) => {
          e.preventDefault();
          start();
        }}
      >
        <Field label="Partition">
          <input value={partition} onChange={(e) => setPartition(e.target.value)} placeholder="all" size={4} />
        </Field>
        <Field label="Start back">
          <input value={back} onChange={(e) => setBack(e.target.value)} placeholder="0" size={5} />
        </Field>
        <Field label="Filter">
          <input value={filter} onChange={(e) => setFilter(e.target.value)} placeholder="text or /field=value" />
        </Field>
        {/* Distinct keys: a reused <button> node would turn the Stop click into a submit. */}
        {live ? (
          <button key="stop" type="button" onClick={stop}>
            Stop
          </button>
        ) : (
          <button key="start" type="submit">
            Start
          </button>
        )}
      </form>
      <p>
        <Badge kind={status === "live" ? "ok" : status.startsWith("error") ? "bad" : "info"}>{status}</Badge> received{" "}
        {num(stats.received)}, dropped by the server {num(stats.dropped)}
      </p>
      <RecordTable records={records} topic={topic} />
    </>
  );
}
