import "./brand.css";
import parts from "./mascot-parts.json";

// A geometria é a do cortisol.sh, com o contorno mais grosso e o olho maior, para ficar nítida em 36 px.
const edge = 38;

function Gills() {
  return parts.gills.map(({ tufts, stem }) => (
    <g key={stem}>
      <path className="edge" d={tufts} strokeWidth={34 + edge} />
      <path className="edge" d={stem} strokeWidth={38 + edge} />
      <path className="gill" d={tufts} strokeWidth="34" />
      <path className="stem" d={stem} strokeWidth="34" />
    </g>
  ));
}

function Eye({ x }: { x: number }) {
  return (
    <>
      <circle className="shape white" cx={x} cy="304" r="80" />
      <g className="pupil">
        <circle className="ink" cx={x + 8} cy="314" r="47" />
        <circle className="white" cx={x - 8} cy="299" r="15" />
      </g>
      <path className="lid" d={`M${x - 74.2} 274A80 80 0 0 1 ${x + 74.2} 274Z`} />
    </>
  );
}

/** Brand é a marca: a cabeça do Corti. No hover do link ele arregala o olho. */
export function Brand({ width = 56 }: { width?: number }) {
  return (
    <svg className="brand-mark" viewBox="9 -5 808 515" width={width} height={Math.round((width * 515) / 808)} aria-hidden="true" focusable="false">
      <Gills />
      <g transform="matrix(-1 0 0 1 826 0)">
        <Gills />
      </g>
      <path className="shape" d={parts.head} />
      <Eye x={295} />
      <Eye x={531} />
      <path className="mouth" d="M367 416Q415 452 463 410" />
    </svg>
  );
}
