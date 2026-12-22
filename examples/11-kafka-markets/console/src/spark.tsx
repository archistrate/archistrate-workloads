// The Lab's Spark bars stream panel (K.5a, DESIGN §5.1, §7.3). Start creates the
// SparkApplication from the spark-bars spec; Stop deletes it (typed confirmation).
// A spec change waits for the next start ("Restart now"). Spark's Kafka source
// keeps its offsets in the checkpoint, so the progress comes from the driver,
// not from consumer-group lag.
import type { ReactNode } from "react";
import { useState } from "react";
import type { BarsTableCheck, LabComponent, SparkQuery, SparkStatus, SpreadsCheck } from "./api.ts";
import { get, send } from "./api.ts";
import { Outcome, useAction, useIsAdmin } from "./admin.tsx";
import { Badge } from "./components.tsx";
import { bytes, num } from "./format.ts";
import { GuardedButton, show } from "./lab.tsx";

export function sparkBadge(sp: SparkStatus | undefined): ReactNode {
  if (!sp || sp.error) return <Badge kind="bad">unknown</Badge>;
  if (!sp.running) return <Badge kind="warn">stopped</Badge>;
  const st = sp.state ?? "Submitted";
  const kind = st === "RunningHealthy" ? "ok" : /Failed|TimedOut|Evicted|Restart|Below|Partial/.test(st) ? "bad" : "info";
  return <Badge kind={kind}>{st}</Badge>;
}

function QueryRow({ q, bound }: { q: SparkQuery; bound: number | undefined }) {
  const l = q.last;
  return (
    <tr>
      <td className="mono">{q.name}</td>
      <td>{q.batches}</td>
      <td>{num(q.input_rows)}</td>
      <td className={bound !== undefined && q.max_batch_rows > bound ? "error" : ""}>
        {num(q.max_batch_rows)}
        {bound !== undefined && q.name === "bars_1m" && <span className="muted small"> of {num(bound)}</span>}
      </td>
      <td>{num(q.rows_dropped_by_watermark)}</td>
      <td>{l ? `#${l.batch_id}: ${num(l.input_rows)} rows, ${num(l.trigger_ms)} ms` : "–"}</td>
      <td>{l ? num(l.processed_rows_per_s, 1) : "–"}</td>
      <td className="mono small">{l?.watermark ?? "–"}</td>
      <td>{l ? `${num(l.state_rows)} rows, ${bytes(l.state_bytes)}` : "–"}</td>
      <td>{q.terminated ? <span className="error">{q.terminated.exception ?? "terminated"}</span> : "–"}</td>
    </tr>
  );
}

function TableCheck() {
  const [check, setCheck] = useState<BarsTableCheck | null>(null);
  const a = useAction();
  return (
    <div>
      <button
        type="button"
        disabled={a.busy}
        onClick={() =>
          void a.run(async () => {
            const c = await get<BarsTableCheck>("/lab/spark-bars/table");
            setCheck(c);
            return `Checked ${c.table}.`;
          })
        }
      >
        Check the Iceberg table
      </button>{" "}
      <span className="muted small">a count on the running application (rows, duplicate bars, minutes without a bar)</span>
      <Outcome result={a.result?.kind === "error" ? a.result : null} />
      {check && (
        <>
          <p>
            <span className="mono">{check.table}</span>: {num(check.rows)} bars, {num(check.keys)} distinct (security,
            minute),{" "}
            {check.duplicates === 0 ? <Badge kind="ok">no duplicates</Badge> : <Badge kind="bad">{num(check.duplicates)} duplicates</Badge>}
            ; latest window ends {check.latest_window_end ?? "–"}; {check.snapshot_count} snapshots.
          </p>
          <table>
            <thead>
              <tr>
                <th>Simulated date</th>
                <th>Bars</th>
                <th>Minutes</th>
                <th>First – last</th>
                <th title="Minutes between the first and last bar without any bar: a gap (R2 from latest)">Missing minutes</th>
              </tr>
            </thead>
            <tbody>
              {check.dates.map((d) => (
                <tr key={d.sim_date}>
                  <td className="mono">{d.sim_date}</td>
                  <td>{num(d.rows)}</td>
                  <td>{num(d.minutes)}</td>
                  <td className="mono small">
                    {d.first.slice(11, 16)} – {d.last.slice(11, 16)}
                  </td>
                  <td className={d.missing_minutes > 0 ? "error" : ""}>{d.missing_minutes}</td>
                </tr>
              ))}
            </tbody>
          </table>
          <h4>Recent snapshots (Iceberg records the streaming query id and epoch: a replayed epoch is skipped)</h4>
          <table>
            <thead>
              <tr>
                <th>Committed</th>
                <th>Operation</th>
                <th>Added</th>
                <th>Total</th>
                <th>Query id</th>
                <th>Epoch</th>
              </tr>
            </thead>
            <tbody>
              {check.snapshots.map((sn) => (
                <tr key={sn.snapshot_id}>
                  <td className="mono small">{sn.committed_at}</td>
                  <td>{sn.operation}</td>
                  <td>{num(sn.added_records)}</td>
                  <td>{num(sn.total_records)}</td>
                  <td className="mono small">{sn.query_id ?? "–"}</td>
                  <td>{sn.epoch_id ?? "–"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  );
}

function SpreadCheck() {
  const [check, setCheck] = useState<SpreadsCheck | null>(null);
  const a = useAction();
  return (
    <div>
      <button
        type="button"
        disabled={a.busy}
        onClick={() =>
          void a.run(async () => {
            const c = await get<SpreadsCheck>("/lab/spark-bars/spreads");
            setCheck(c);
            return `Checked ${c.table}.`;
          })
        }
      >
        Check the spreads
      </button>{" "}
      <span className="muted small">each trade with its security's latest quote at or before it (Iceberg trade_spreads)</span>
      <Outcome result={a.result?.kind === "error" ? a.result : null} />
      {check && (
        <p>
          <span className="mono">{check.table}</span>, checkpoint <span className="mono">{check.checkpoint}</span>:{" "}
          {num(check.trades)} trades, {num(check.with_quote)} with a quote ({num(check.without_quote)} without one in the
          lookback), median effective spread {num(check.median_effective_spread_bps, 1)} bps, oldest quote{" "}
          {num((check.max_quote_age_ms ?? 0) / 1000, 1)} s.{" "}
          {check.duplicates + check.quote_after_trade > 0 && (
            <Badge kind="bad">
              {num(check.duplicates)} duplicates, {num(check.quote_after_trade)} quotes after their trade
            </Badge>
          )}{" "}
          Up to {check.compared_until ?? "–"}: {num(check.compared_trades)} trades here, {num(check.trades_in_bars)} in the bars
          (equal without late trades).
        </p>
      )}
    </div>
  );
}

export function SparkPanel({ c, onDone }: { c: LabComponent; onDone: () => void }) {
  const admin = useIsAdmin();
  const a = useAction();
  const sp = c.spark;
  const queries = Object.values(sp?.progress?.queries ?? {});
  const bound = sp?.started_spec?.max_offsets_per_trigger as number | undefined;
  const act = (label: string, path: string, confirm?: string) =>
    void a.run(async () => {
      const r = await send<{ generation?: number; args?: string[] }>("POST", `/lab/spark-bars/${path}`, { confirm });
      onDone();
      return `${label}${r.generation !== undefined ? ` at generation ${r.generation}` : ""}${r.args ? `: bars_stream.py ${r.args.join(" ")}` : ""}.`;
    });
  return (
    <div>
      <p>
        {sparkBadge(sp)}{" "}
        {sp?.running ? (
          <>
            SparkApplication <span className="mono">{sp.application}</span> since {sp.created}, started by {sp.started_by ?? "?"} at
            generation {sp.generation ?? "?"}{" "}
            {sp.in_sync ? <Badge kind="ok">in sync</Badge> : <Badge kind="warn">pending: the spec changed, restart to apply it</Badge>}
            {sp.attempt && <> · attempt {sp.attempt.id ?? 0} ({sp.attempt.restartCounter ?? 0} restarts)</>}
            {sp.driver && (
              <>
                {" "}
                · driver <span className="mono">{sp.driver.name}</span> {sp.driver.phase}
              </>
            )}
          </>
        ) : (
          <>not running</>
        )}
      </p>
      {sp?.error && <div className="error">{sp.error}</div>}
      {sp?.state_message && <div className="muted small">{sp.state_message}</div>}
      {sp?.progress?.error && <div className="muted small">Progress: {sp.progress.error}</div>}
      {sp?.progress?.ledger_error && (
        <div className="error">The reconciliation ledger isn't written: {sp.progress.ledger_error}</div>
      )}
      {sp?.started_spec && <p className="muted small">Running with {show(sp.started_spec)}.</p>}
      {admin && (
        <div className="toolbar">
          <button type="button" disabled={a.busy || sp?.running === true} onClick={() => act("Started", "start")}>
            Start
          </button>{" "}
          <GuardedButton
            label="Restart now"
            component={c.name}
            fields={["the running stream"]}
            busy={a.busy}
            disabled={!sp?.running}
            onRun={(confirm) => act("Restarted", "restart", confirm)}
          />{" "}
          <GuardedButton
            label="Stop"
            component={c.name}
            fields={["the running stream"]}
            busy={a.busy}
            disabled={!sp?.running}
            onRun={(confirm) => act("Stopped", "stop", confirm)}
          />
          <Outcome result={a.result} />
        </div>
      )}
      {queries.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>Query</th>
              <th>Batches</th>
              <th>Input rows</th>
              <th title="The largest micro-batch since the driver started; maxOffsetsPerTrigger bounds it (B5)">Largest batch</th>
              <th title="Late trades behind the watermark, dropped by the stateful operators (S1)">Dropped by watermark</th>
              <th>Last batch</th>
              <th>Rows/s</th>
              <th>Watermark (simulated)</th>
              <th>State</th>
              <th>Terminated</th>
            </tr>
          </thead>
          <tbody>
            {queries.map((q) => (
              <QueryRow key={q.name} q={q} bound={bound} />
            ))}
          </tbody>
        </table>
      )}
      <p className="muted small">
        Totals count since this driver started ({sp?.progress?.driver_started_at ?? "–"}). Spark's Kafka source keeps its
        offsets in its S3 checkpoint and never commits them to a group, so Kafka Exporter shows no lag for{" "}
        <span className="mono">ex11.spark*</span>: this progress is read from the driver instead. Bars are on the{" "}
        <a href="#/lake">Lake</a> page (Iceberg) and on topic <span className="mono">ex11.markets.bars.1m.v1</span>.
      </p>
      {sp?.running && <TableCheck />}
      {sp?.running && sp.started_spec?.spread !== false && <SpreadCheck />}
    </div>
  );
}
