// The Lab's batch-against-stream panel (K.5b, DESIGN §5.1 "Spark: reconcile",
// §7.4): one run of reconcile.py per request, for a simulated date and a
// checkpoint of the bars stream. The result is the run's report in the lake
// bucket. A difference is explained when the trades behind the stream's
// watermark account for it, bar by bar and micro-batch by micro-batch.
import type { FormEvent, ReactNode } from "react";
import { useState } from "react";
import type { ReconcileBar, ReconcileReport, ReconcileRun, ReconcileView } from "./api.ts";
import { send } from "./api.ts";
import { Outcome, useAction, useIsAdmin } from "./admin.tsx";
import { Badge, Field, Status } from "./components.tsx";
import { num } from "./format.ts";
import { useApi } from "./hooks.ts";

const VERDICT: Record<ReconcileReport["verdict"], { kind: "ok" | "warn" | "bad"; text: string }> = {
  equal: { kind: "ok", text: "equal" },
  explained: { kind: "ok", text: "explained by the watermark" },
  unexplained: { kind: "bad", text: "unexplained" },
  incomplete: { kind: "warn", text: "nothing to compare" },
  error: { kind: "bad", text: "failed" },
};

function verdictBadge(r: ReconcileReport): ReactNode {
  const v = VERDICT[r.verdict];
  return <Badge kind={v.kind}>{v.text}</Badge>;
}

const FIELDS = ["open", "high", "low", "close", "volume", "vwap", "trade_count"] as const;
const LABEL = { open: "O", high: "H", low: "L", close: "C", volume: "V", vwap: "vwap", trade_count: "trades" } as const;

function side(bar: ReconcileBar | null, other: ReconcileBar | null): ReactNode {
  if (!bar) return <span className="muted">no bar</span>;
  return (
    <span className="mono small">
      {FIELDS.map((f) => (
        <span key={f} className={other && String(bar[f]) !== String(other[f]) ? "error" : ""}>
          {LABEL[f]}={f === "vwap" ? num(bar[f], 6) : bar[f]}{" "}
        </span>
      ))}
    </span>
  );
}

function Report({ r }: { r: ReconcileReport }) {
  const { scope, bars, trades, dropped, input } = r;
  if (!scope || !bars || !trades || !dropped || !input) return <div className="error">{r.error}</div>;
  return (
    <div>
      <p>
        {num(bars.compared)} bars compared up to {scope.closed_until}: {num(bars.equal)} equal, {num(bars.explained)} explained,{" "}
        {num(bars.unexplained)} unexplained
        {bars.duplicates > 0 && <span className="error">, {num(bars.duplicates)} duplicates</span>}. Read by micro-batches{" "}
        {scope.first_batch}–{scope.last_batch} of checkpoint <span className="mono">{r.checkpoint}</span>.
      </p>
      <table className="compact">
        <tbody>
          <tr>
            <td>Trades in the batch job's bars</td>
            <td>{num(trades.batch)}</td>
          </tr>
          <tr>
            <td>Trades in the stream's bars</td>
            <td>{num(trades.stream)}</td>
          </tr>
          <tr>
            <th>Difference</th>
            <th>{num(trades.difference)}</th>
          </tr>
          <tr>
            <td title="Spark's own counter, from the ledger of the batches that read this date">
              Rows Spark dropped behind the watermark (<span className="mono">numRowsDroppedByWatermark</span>)
            </td>
            <td>{num(dropped.dropped_by_watermark)}</td>
          </tr>
          <tr>
            <td>− of them in minutes still open</td>
            <td>{num(dropped.in_open_minutes)}</td>
          </tr>
          <tr>
            <td>− of them from other dates in the same batches</td>
            <td>{num(dropped.other_dates)}</td>
          </tr>
          <tr>
            <td title="A producer's retry of a trade that is counted once already">− of them duplicates</td>
            <td>{num(dropped.late_duplicates)}</td>
          </tr>
        </tbody>
      </table>
      {dropped.batches_that_disagree.length > 0 && (
        <div className="error">
          Spark's count differs from the late trades found in the lake in batches{" "}
          {dropped.batches_that_disagree.map((b) => `${b.batch_id} (${b.spark_dropped} against ${b.late})`).join(", ")}.
        </div>
      )}
      {input.batches_with_lost_records.length > 0 && (
        <div className="error">
          Spark read fewer records than the lake has in batches {input.batches_with_lost_records.join(", ")}: retention ran first.
        </div>
      )}
      <p className="muted small">
        {input.not_in_lake > 0 && <>{num(input.not_in_lake)} records were no valid trade (poison: lake-sink's DLQ has them). </>}
        {scope.not_read_before_start > 0 && <>{num(scope.not_read_before_start)} trades are older than the stream's first offsets. </>}
        {scope.not_read_after_end > 0 && <>{num(scope.not_read_after_end)} trades came after its last compared batch. </>}
        {scope.limited_by && <>The comparison ends at batch {scope.last_usable_batch}: {scope.limited_by}. </>}
        The whole day from the lake is in <span className="mono">{r.batch_table?.table}</span> ({num(r.batch_table?.rows)} bars).
      </p>
      {r.samples && r.samples.length > 0 && (
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Bar</th>
                <th>Status</th>
                <th>Batch (every trade)</th>
                <th>Stream</th>
              </tr>
            </thead>
            <tbody>
              {r.samples.map((x) => (
                <tr key={`${x.security_id}/${x.window_start}`}>
                  <td className="mono small nowrap">
                    {x.security_id} {x.window_start.slice(11, 16)}
                  </td>
                  <td>
                    <Badge kind={x.status === "explained" ? "ok" : "bad"}>{x.status}</Badge>
                  </td>
                  <td>{side(x.batch, x.stream)}</td>
                  <td>{side(x.stream, x.batch)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

function RunForm({ v, onDone }: { v: ReconcileView; onDone: () => void }) {
  const [date, setDate] = useState("");
  const [checkpoint, setCheckpoint] = useState("");
  const a = useAction();
  const chosenDate = date || (v.dates.at(-1) ?? "");
  const chosenCheckpoint = checkpoint || v.default_checkpoint;
  const full = v.active.length >= v.max_concurrent;
  const submit = (e: FormEvent) => {
    e.preventDefault();
    void a.run(async () => {
      const r = await send<{ run_id: string }>("POST", "/lab/spark-reconcile", {
        sim_date: chosenDate,
        checkpoint: chosenCheckpoint,
      });
      onDone();
      return `Run ${r.run_id} started for ${chosenDate}, checkpoint ${chosenCheckpoint}.`;
    });
  };
  const checkpoints = v.checkpoints.includes(v.default_checkpoint) ? v.checkpoints : [v.default_checkpoint, ...v.checkpoints];
  return (
    <>
      <form className="toolbar" onSubmit={submit}>
        <Field label="Simulated date (in the lake)">
          <select value={chosenDate} onChange={(e) => setDate(e.target.value)}>
            {v.dates.map((d) => (
              <option key={d}>{d}</option>
            ))}
          </select>
        </Field>
        <Field label="Checkpoint of the stream">
          <select value={chosenCheckpoint} onChange={(e) => setCheckpoint(e.target.value)}>
            {checkpoints.map((c) => (
              <option key={c}>{c}</option>
            ))}
          </select>
        </Field>
        <button type="submit" disabled={a.busy || full || chosenDate === ""}>
          Reconcile
        </button>
        {full && (
          <span className="muted small">
            {v.active.join(", ")} running: at most {v.max_concurrent} Spark application{v.max_concurrent === 1 ? "" : "s"} at once
            (memory). Stop the bars stream first; its bars and its ledger stay.
          </span>
        )}
      </form>
      <Outcome result={a.result} />
    </>
  );
}

function Runs({ runs, onDone }: { runs: ReconcileRun[]; onDone: () => void }) {
  const admin = useIsAdmin();
  const a = useAction();
  if (runs.length === 0) return null;
  return (
    <>
      {runs.map((r) => (
        <p key={r.run_id}>
          <Badge kind={r.failed ? "bad" : "info"}>{r.failed ? "failed" : (r.state ?? "Submitted")}</Badge> Run{" "}
          <span className="mono">{r.run_id}</span> for {r.sim_date}, checkpoint <span className="mono">{r.checkpoint}</span>, by{" "}
          {r.started_by}.{" "}
          {admin && (
            <button
              type="button"
              disabled={a.busy}
              onClick={() =>
                void a.run(async () => {
                  await send("DELETE", `/lab/spark-reconcile/${encodeURIComponent(r.run_id)}`, {});
                  onDone();
                  return `Run ${r.run_id} ${r.over ? "removed" : "cancelled"}.`;
                })
              }
            >
              {r.over ? "Remove" : "Cancel"}
            </button>
          )}
          {r.message && <span className="muted small"> {r.message}</span>}
        </p>
      ))}
      <Outcome result={a.result} />
    </>
  );
}

export function ReconcilePanel() {
  const admin = useIsAdmin();
  const view = useApi<ReconcileView>("/lab/spark-reconcile", 5000);
  const [open, setOpen] = useState<string | null>(null);
  return (
    <section>
      <h2>Spark: reconcile</h2>
      <p className="muted small">
        A batch job recomputes a simulated date's bars from the raw lake and compares them with the stream's. Batch keeps a
        trade that arrived behind the watermark, the stream drops it: with <span className="mono">late_pct</span> 0 the bars
        are equal, otherwise the difference is the trades Spark dropped (experiment S1).
      </p>
      <Status state={view}>
        {(v) => {
          const reported = new Set(v.reports.map((r) => r.run_id));
          const shown = open ?? v.reports[0]?.run_id;
          return (
            <>
              {admin && <RunForm v={v} onDone={view.reload} />}
              <Runs runs={v.runs.filter((r) => !r.over || (r.failed && !reported.has(r.run_id)))} onDone={view.reload} />
              {v.reports.length === 0 ? (
                <p className="muted">No report yet.</p>
              ) : (
                <table>
                  <thead>
                    <tr>
                      <th>Run (UTC)</th>
                      <th>Simulated date</th>
                      <th>Checkpoint</th>
                      <th>Result</th>
                      <th>Bars</th>
                      <th>Batch − stream trades</th>
                      <th>Dropped by the watermark</th>
                    </tr>
                  </thead>
                  <tbody>
                    {v.reports.map((r) => (
                      <tr key={r.run_id} className="clickable" onClick={() => setOpen(r.run_id)}>
                        <td className="mono">{r.run_id}</td>
                        <td className="mono">{r.sim_date}</td>
                        <td className="mono">{r.checkpoint}</td>
                        <td>{verdictBadge(r)}</td>
                        <td>{num(r.bars?.compared)}</td>
                        <td>{num(r.trades?.difference)}</td>
                        <td>{num(r.dropped?.dropped_by_watermark)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
              {v.reports
                .filter((r) => r.run_id === shown)
                .map((r) => (
                  <div key={r.run_id}>
                    <h3>
                      Run {r.run_id}: {r.sim_date} {verdictBadge(r)}
                    </h3>
                    <Report r={r} />
                  </div>
                ))}
            </>
          );
        }}
      </Status>
    </section>
  );
}
