// A status or reason in words, with the API code in the tooltip and the explanation behind the hint.
// A code this build has no word for is shown as it came (b3-ui.md, M4).
import { FieldHelp } from "../help/FieldHelp";
import { helpEntries } from "../help/resolve";

export function wordFor(id: string | undefined, code: string): string {
  return (id === undefined ? undefined : helpEntries[id]?.label) ?? code;
}

export function Word({ id, code, hint = true }: { id: string | undefined; code: string | null; hint?: boolean }) {
  if (code === null || code === "") return <>—</>;
  return (
    <>
      <span title={`Код: ${code}`}>{wordFor(id, code)}</span>
      {hint && id !== undefined && helpEntries[id] !== undefined ? (
        <>
          {" "}
          <FieldHelp id={id} />
        </>
      ) : null}
    </>
  );
}
