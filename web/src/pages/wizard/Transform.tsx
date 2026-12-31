import { useMemo, useState } from "react";
import { useObjects } from "../../lib/api";
import { Button, Card, Failure } from "../../ui/base";
import { Preview, usePreview } from "../../ui/Preview";
import { Steps, Unfinished, unfinished } from "../../ui/Steps";
import { missing } from "../../lib/steps";
import type { StepProps } from "./Wizard";

/** TransformStep põe as etapas de um lado e o efeito delas em registros reais do outro. */
export function TransformStep({ spec, change, catalog, source, skip }: StepProps & { skip: () => void }) {
  const objects = useObjects(source?.id ?? "");
  const streams = spec.streams.map((s) => s.source);
  const [picked, setPicked] = useState(streams[0] ?? "");
  const stream = streams.includes(picked) ? picked : (streams[0] ?? "");
  // Uma etapa pela metade não vai para a prévia. Ela só acusaria o que a tela já diz.
  const whole = useMemo(() => spec.steps.filter((s) => {
    const known = catalog.steps.find((k) => k.kind === s.kind);
    return known !== undefined && missing(known, s).length === 0;
  }), [spec.steps, catalog]);
  const preview = usePreview(source?.id ?? "", stream, spec.source_options, whole, catalog.steps);
  return (
    <div className="split even">
      <div className="stack">
        <Card title="O que muda no caminho?" text="As etapas rodam na ordem da lista. Cada uma recebe o que a anterior soltou." actions={spec.steps.length === 0 && <Button onClick={skip}>Copiar sem mudar nada</Button>}>
          <Failure error={objects.error} retry={() => void objects.refetch()} />
          <Steps steps={spec.steps} change={(steps) => change({ steps })} catalog={catalog} objects={objects.data?.items ?? []} streams={streams} reports={preview.data?.steps} />
        </Card>
        <Unfinished names={unfinished(spec.steps, catalog)} />
      </div>
      <Preview preview={preview} streams={streams} stream={stream} setStream={setPicked} />
    </div>
  );
}
