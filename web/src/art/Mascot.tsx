// O viewBox de cada desenho. Reservar o espaço evita que a página pule quando a imagem chega.
const poses = {
  calm: { width: 798, height: 886 },
  tense: { width: 798, height: 886 },
  oncall: { width: 844, height: 1010 },
  search: { width: 812, height: 886 },
  heavy: { width: 1006, height: 890 },
} as const;

export type Pose = keyof typeof poses;

/** Mascot é o Corti parado. O texto ao lado diz o que ele comenta, então a imagem não repete para o leitor de tela. */
export function Mascot({ pose, height = 140 }: { pose: Pose; height?: number }) {
  const p = poses[pose];
  return <img className="mascot" src={`/mascot/${pose}.svg`} alt="" width={Math.round((height * p.width) / p.height)} height={height} draggable={false} />;
}
