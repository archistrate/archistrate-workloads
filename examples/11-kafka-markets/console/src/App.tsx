import type { User } from "./api.ts";
import { Status } from "./components.tsx";
import { useApi } from "./hooks.ts";
import { Broker, Overview, Partition, Topic, Topics } from "./pages.tsx";
import { href, useRoute } from "./router.ts";

function Page({ route }: { route: string[] }) {
  const [a, b, c, d] = route;
  if (a === "brokers" && b !== undefined) return <Broker id={b} />;
  if (a === "topics" && b !== undefined && c === "partitions" && d !== undefined) return <Partition topic={b} id={d} />;
  if (a === "topics" && b !== undefined) return <Topic name={b} />;
  if (a === "topics") return <Topics />;
  if (a === "lab") return <p className="muted">The Lab area (parameters, start/stop) arrives with Step K.3.</p>;
  return <Overview />;
}

export function App() {
  const route = useRoute();
  const me = useApi<User>("/me");
  const area = route[0] === "lab" ? "lab" : "cluster";
  return (
    <>
      <header>
        <span className="brand">Kafka lab console</span>
        <nav>
          <a className={area === "cluster" ? "active" : ""} href={href()}>
            Cluster
          </a>
          <a className={route[0] === "topics" ? "active sub" : "sub"} href={href("topics")}>
            Topics
          </a>
          <a className={area === "lab" ? "active" : ""} href={href("lab")}>
            Lab
          </a>
        </nav>
        <span className="user">
          {me.data && (
            <>
              {me.data.username} · {me.data.admin ? "kafka-admin" : "kafka-viewer"} ·{" "}
              <a href="/oauth2/sign_out">sign out</a>
            </>
          )}
        </span>
      </header>
      <main>
        <Status state={me}>{() => <Page route={route} />}</Status>
      </main>
    </>
  );
}
