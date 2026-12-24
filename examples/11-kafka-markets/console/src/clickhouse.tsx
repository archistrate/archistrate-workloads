// ClickHouse (K.7a, K.7b, DESIGN §7.6): the same trades through each ingestion path, one
// table per path. The BFF reads them with a user that may only SELECT. The counts
// are compared with the auditor's for exactly the offsets the auditor has read and
// the path's group has committed, so a difference is a finding and not a delay.
import type { ClickHouseReconcile, ClickHouseView } from "./api.ts";
import { Badge, Status } from "./components.tsx";
import { num } from "./format.ts";
import { useApi } from "./hooks.ts";
import { href } from "./router.ts";

function seconds(ms: number | null | undefined): string {
  return ms === null || ms === undefined ? "–" : `${num(ms / 1000, 1)} s`;
}

function Replicas({ view }: { view: ClickHouseView }) {
  return (
    <table>
      <thead>
        <tr>
          <th>Replica</th>
          {view.paths.map((p) => (
            <th key={p.table} colSpan={2}>
              {p.title} <span className="mono muted small">{p.table}</span>
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {view.replicas.map((r) => (
          <tr key={r.name}>
            <td className="mono">{r.name}</td>
            {r.error !== null ? (
              <td className="error" colSpan={2 * view.paths.length}>
                {r.error}
              </td>
            ) : (
              view.paths.flatMap((p) => {
                const t = r.tables.find((x) => x.table === p.table);
                return [
                  <td key={`${p.table}-rows`}>{num(t?.rows)} rows</td>,
                  <td key={`${p.table}-age`} title="Age of the newest record in the table, from its Kafka timestamp">
                    {t?.newest_age_ms === null ? "nothing in the last hour" : `newest ${seconds(t?.newest_age_ms)} old`}
                  </td>,
                ];
              })
            )}
          </tr>
        ))}
        <tr>
          <td title="From the record's Kafka timestamp to its INSERT, over the last 5 minutes">Kafka → table, p50 / p99</td>
          {view.paths.map((p) => {
            const l = view.latency.find((x) => x.table === p.table);
            return (
              <td key={p.table} colSpan={2}>
                {l && l.records > 0 ? `${seconds(l.p50_ms)} / ${seconds(l.p99_ms)}` : "no records in the last 5 minutes"}
              </td>
            );
          })}
        </tr>
      </tbody>
    </table>
  );
}

const STATES = {
  equal: <Badge kind="ok">equal</Badge>,
  different: <Badge kind="bad">different</Badge>,
  waiting: <Badge kind="info">waiting</Badge>,
  expired: <Badge kind="warn">expired</Badge>,
};

function Connect({ view }: { view: ClickHouseView }) {
  if (view.connect === null) return null;
  const { connectors, error } = view.connect;
  return (
    <section>
      <h2>Kafka Connect</h2>
      {error !== null && <p className="error">{error}</p>}
      {error === null && connectors.length === 0 && <p className="muted small">No connector yet.</p>}
      {connectors.map((c) => {
        const failed = c.error ?? c.tasks.find((t) => t.error !== null)?.error ?? null;
        return (
          <p key={c.name} className="small">
            Connector <span className="mono">{c.name}</span>{" "}
            <Badge kind={c.state === "RUNNING" ? "ok" : c.state === null ? "info" : "warn"}>{c.state ?? "starting"}</Badge>{" "}
            {c.tasks.map((t) => (
              <span key={t.id}>
                task {t.id} <Badge kind={t.state === "RUNNING" ? "ok" : "bad"}>{t.state}</Badge>{" "}
              </span>
            ))}
            {c.exactly_once ? "exactly once" : "at least once"}
            {c.restarts > 0 && `, restarted ${num(c.restarts)} times by the operator`}.
            {failed !== null && <span className="error"> {failed}</span>}
          </p>
        );
      })}
      <p className="muted small">
        What it couldn't use, or gave up on, is in the topic{" "}
        <a className="mono" href={href("topics", "ex11.connect.dlq")}>
          ex11.connect.dlq
        </a>
        . It gives up on whole batches, so records there may be missing in its table.
      </p>
    </section>
  );
}

function Reconcile() {
  const state = useApi<ClickHouseReconcile>("/clickhouse/reconcile", 15000);
  return (
    <section>
      <h2>Against the auditor</h2>
      <Status state={state}>
        {(r) => (
          <>
            {r.paths.map((p) => (
              <div key={p.table}>
                <h3>
                  {p.title} {STATES[p.state]}
                </h3>
                <p className="small">
                  Group{" "}
                  <a className="mono" href={href("groups", p.group)}>
                    {p.group}
                  </a>
                  .{" "}
                  {p.state === "waiting"
                    ? "It hasn't committed past what the auditor has read yet. This takes a few seconds, or as long as its lag; at the simulated night, ch-sink's last batches stay open until the next day starts."
                    : `Everything the auditor had read at ${p.as_of} (${num(p.age_s)} s ago): ${num(p.duplicates)} duplicates, ${num(p.missing)} missing.`}
                  {p.state === "expired" &&
                    " The table keeps a day and the auditor's view is older: reset the view in the Lab to compare again."}
                  {(p.invalid ?? 0) > 0 &&
                    ` Another ${num(p.invalid)} rows are no trades: this path has no place to check a record.`}
                  {p.auditor_clean === false && " The auditor finds loss or duplicates in the topic itself."}
                </p>
                {p.partitions.length > 0 && (
                  <table className="compact">
                    <thead>
                      <tr>
                        <th>Partition</th>
                        <th>Offsets</th>
                        <th title="The auditor's records without the poison ones">Expected</th>
                        <th>Rows</th>
                        <th>Duplicates</th>
                        <th>Missing</th>
                      </tr>
                    </thead>
                    <tbody>
                      {p.partitions.map((x) => (
                        <tr key={x.partition}>
                          <td>{x.partition}</td>
                          <td className="mono">
                            {x.first}–{x.last}
                          </td>
                          <td>{num(x.expected)}</td>
                          <td>{num(x.rows)}</td>
                          <td className={x.duplicates > 0 ? "error" : ""}>{num(x.duplicates)}</td>
                          <td className={x.missing !== 0 ? "error" : ""}>{num(x.missing)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </div>
            ))}
          </>
        )}
      </Status>
    </section>
  );
}

function Bars({ view }: { view: ClickHouseView }) {
  const first = view.bars[0];
  return (
    <section>
      <h2>Newest bars</h2>
      <p className="muted small">
        <span className="mono">bars_1m</span>: an AggregatingMergeTree that a materialized view fills from the Kafka engine's
        table as the trades arrive.{" "}
        {first ? `Simulated minute ${first.sim_date} ${first.window_start.slice(11, 16)} (still filling), top 10 by volume.` : "No bars yet."}
      </p>
      {first && (
        <table className="compact">
          <thead>
            <tr>
              <th>Ticker</th>
              <th>Open</th>
              <th>High</th>
              <th>Low</th>
              <th>Close</th>
              <th>VWAP</th>
              <th>Volume</th>
              <th>Trades</th>
            </tr>
          </thead>
          <tbody>
            {view.bars.map((b) => (
              <tr key={b.security_id}>
                <td title={b.security_id}>{b.ticker}</td>
                <td>{num(b.open, 4)}</td>
                <td>{num(b.high, 4)}</td>
                <td>{num(b.low, 4)}</td>
                <td>{num(b.close, 4)}</td>
                <td>{num(b.vwap, 4)}</td>
                <td>{num(b.volume)}</td>
                <td>{num(b.trade_count)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}

export function ClickHouse() {
  const state = useApi<ClickHouseView>("/clickhouse", 5000);
  return (
    <>
      <h1>ClickHouse</h1>
      <p className="muted small">
        The trades topic arrives in database <span className="mono">{state.data?.database ?? "…"}</span> once per ingestion
        path, each in its own table. ClickHouse's own Kafka engine needs no other service, but after a crash it can write a
        block twice. The example's consumer <a href={href("lab")}>ch-sink</a> names each batch, so ClickHouse drops a repeated
        one.
        {state.data?.connect && " Kafka Connect is configuration only: its sink keeps its own offsets in ClickHouse Keeper."}
      </p>
      <Status state={state}>
        {(view) => (
          <>
            <Replicas view={view} />
            {view.errors !== null && view.errors.records > 0 && (
              <p className="small">
                <Badge kind="warn">{num(view.errors.records)} refused</Badge> records the Kafka engine couldn't use (table{" "}
                <span className="mono">trades_kafka_errors</span>), the last at {view.errors.last_at}: {view.errors.last_error}
              </p>
            )}
            <Connect view={view} />
            <Bars view={view} />
          </>
        )}
      </Status>
      <Reconcile />
    </>
  );
}
