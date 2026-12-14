// «Захист → Сповіщення»: active CRITICAL alerts and the acknowledgement that stops their Telegram repeats.
import { useCallback, useEffect, useState } from "react";

import { ApiCallError, apiGet, apiSend, type Schemas, type Session } from "../api/client";
import { openUiSocket } from "../api/socket";
import { usePolled } from "../api/usePolled";
import { asError, type UiError } from "../errors";
import { FieldHelp } from "../help/FieldHelp";
import { readAlerts } from "../shell/useShellData";
import { ErrorBanner } from "../ui/ErrorBanner";
import { Empty, SourceState } from "../ui/States";

type Props = {
  session: Session;
  onUnauthorized: () => void;
};

export function AlertsScreen({ session, onUnauthorized }: Props) {
  const [tick, setTick] = useState(0);
  const source = usePolled(
    useCallback(() => apiGet<Schemas["AlertsResponse"]>(session, "/system/alerts"), [session]),
    onUnauthorized,
    "Не вдалося прочитати сповіщення",
    { tick },
  );
  const [error, setError] = useState<UiError | null>(null);
  const [sending, setSending] = useState<string | null>(null);
  const update = source.update;

  useEffect(() => {
    let stop = false;
    const close = openUiSocket(
      session,
      ["alerts"],
      (_channel, data) => {
        const rows = readAlerts(data);
        if (rows !== null) update((body) => ({ ...body, alerts: rows }));
      },
      () => {
        if (!stop) onUnauthorized();
      },
    );
    return () => {
      stop = true;
      close();
    };
  }, [session, onUnauthorized, update]);

  function acknowledge(alertId: string) {
    setSending(alertId);
    setError(null);
    void apiSend<Schemas["AlertAcknowledged"]>(session, "POST", `/system/alerts/${encodeURIComponent(alertId)}/ack`)
      .then(() => setTick((value) => value + 1))
      .catch((caught: unknown) => {
        if (caught instanceof ApiCallError && caught.status === 401) {
          onUnauthorized();
          return;
        }
        setError(asError(caught, "Запит не виконано"));
      })
      .finally(() => setSending(null));
  }

  const alerts = source.data?.alerts ?? [];

  return (
    <section className="stack">
      <h2>
        Критичні сповіщення <FieldHelp id="action.ack_alert" />
      </h2>
      <ErrorBanner error={error} onDismiss={() => setError(null)} />
      <SourceState data={source.data} error={source.error} />
      {source.data !== null && source.error === null && alerts.length === 0 ? (
        <Empty title="Активних критичних сповіщень немає">
          Сповіщення з'являється, коли бот не може сам відновити безпечний стан. Якщо налаштований Telegram, воно
          приходить і туди.
        </Empty>
      ) : null}
      {alerts.length > 0 ? (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>
                  Ключ <FieldHelp id="column.alert.key" />
                </th>
                <th>
                  Текст <FieldHelp id="column.alert.text" />
                </th>
                <th>Доставлено / сталося</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {alerts.map((alert) => (
                <tr key={alert.alert_id}>
                  <td>{alert.key}</td>
                  <td>{alert.text}</td>
                  <td>
                    {alert.deliveries} / {alert.occurrences}
                  </td>
                  <td>
                    {alert.acknowledged ? (
                      "підтверджено"
                    ) : (
                      <button type="button" disabled={sending !== null} onClick={() => acknowledge(alert.alert_id)}>
                        {sending === alert.alert_id ? "Підтверджую…" : "Підтвердити"}
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}
    </section>
  );
}
