// The Emergency Stop request of the dialog: one scope, no confirmation headers (decision 0054, a stop only lowers
// risk), and the sentence that reports the answer.
import { apiSend, type Schemas, type Session } from "../api/client";

export async function sendStop(session: Session, scope: string, accountName: string): Promise<string> {
  if (scope === "all") {
    const body = await apiSend<Schemas["EmergencyStopAllResult"]>(session, "POST", "/system/emergency-stop");
    return allStoppedText(body);
  }
  const body = await apiSend<Schemas["EmergencyStopStarted"]>(
    session,
    "POST",
    `/system/accounts/${encodeURIComponent(scope)}/emergency-stop`,
  );
  return startedText(body, accountName);
}

function startedText(body: Schemas["EmergencyStopStarted"], name: string): string {
  const tail = body.unattended
    ? " Процес цей акаунт не веде: позиції закрийте на біржі."
    : " Протокол продовжить сам.";
  return `Emergency Stop для ${name} записано.${tail}`;
}

function allStoppedText(body: Schemas["EmergencyStopAllResult"]): string {
  const failed = body.failed.length === 0 ? "" : ` Не записано: ${body.failed.length}.`;
  const alone =
    body.unattended.length === 0 ? "" : ` Без задачі протоколу: ${body.unattended.length} — закрийте позиції на біржі.`;
  return `Зупинку записано для ${body.started.length} акаунтів.${failed}${alone}`;
}
