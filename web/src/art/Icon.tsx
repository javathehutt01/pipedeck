// Ícones de traço único em uma grade de 20. O nome diz o que fazem, não o que parecem.
const paths = {
  home: "M3 9 10 3l7 6v8h-5v-5H8v5H3z",
  pipelines: "M2.5 5h4a3 3 0 0 1 3 3v4a3 3 0 0 0 3 3h5M14.5 12l3 3-3 3M12 5h5.5",
  connectors: "M7 2v5M13 2v5M4.5 7h11v3a5.5 5.5 0 0 1-11 0zM10 15.5V18",
  workers: "M6 6h8v8H6zM8 2.5V6M12 2.5V6M8 14v3.5M12 14v3.5M2.5 8H6M2.5 12H6M14 8h3.5M14 12h3.5",
  monitoring: "M2.5 17.5h15M4 14l4-5 3 3 5.5-7",
  activity: "M6.5 5H17M6.5 10H17M6.5 15H17M3 5h.1M3 10h.1M3 15h.1",
  people: "M7.5 9.5a3 3 0 1 0 0-6 3 3 0 0 0 0 6M2 16.5c0-3 2.4-4.8 5.5-4.8s5.5 1.8 5.5 4.8M13 3.8a3 3 0 0 1 0 5.4M15 12.3c1.8.7 3 2.2 3 4.2",
  settings: "M3 5h8M15 5h2M3 10h2M9 10h8M3 15h9M16 15h1M13 3v4M7 8v4M14 13v4",
  search: "M9 15A6 6 0 1 0 9 3a6 6 0 0 0 0 12M13.5 13.5 17.5 17.5",
  plus: "M10 4v12M4 10h12",
  check: "m4 10.5 4 4 8-9",
  close: "m5 5 10 10M15 5 5 15",
  warning: "M10 3 18 16.5H2zM10 8.5v3.5M10 14.2v.1",
  info: "M10 18a8 8 0 1 0 0-16 8 8 0 0 0 0 16M10 9v5M10 6.2v.1",
  chevron: "m7.5 5 5 5-5 5",
  expand: "m5 7.5 5 5 5-5",
  arrow: "M3 10h13M11.5 5.5 16 10l-4.5 4.5",
  back: "m12 4-6 6 6 6",
  play: "M6 4v12l9.5-6z",
  redo: "M16.5 8.5A7 7 0 1 0 17 11M17 4v4.5h-4.5",
  trash: "M3.5 5.5h13M8 5.5V3.5h4v2M5.5 5.5l.8 11h7.4l.8-11M8.5 9v4.5M11.5 9v4.5",
  copy: "M7.5 7.5h9v9h-9zM12.5 7.5v-4h-9v9h4",
  edit: "M3.5 16.5l.8-3.8L13.5 3.5l3 3-9.2 9.2zM11.5 5.5l3 3",
  menu: "M3 5h14M3 10h14M3 15h14",
  exit: "M8 3H3.5v14H8M12.5 6.5 16 10l-3.5 3.5M16 10H7.5",
  audit: "M10 2.5 16.5 5v5c0 4-2.7 6.3-6.5 7.5C6.2 16.3 3.5 14 3.5 10V5zM7 10l2.2 2.2L13 8",
  up: "M10 16V4.5M5 9l5-5 5 5",
  down: "M10 4v11.5M5 11l5 5 5-5",
  clock: "M10 18a8 8 0 1 0 0-16 8 8 0 0 0 0 16M10 5.5V10l3 2",
  transform: "M3 6h3.5l6 8H17M14.5 11.5 17 14l-2.5 2.5M3 14h3.5l1.7-2.3M11 8.2 12.5 6H17M14.5 3.5 17 6l-2.5 2.5",
  source: "M3 3.5h6M3 3.5v13h6M7.5 10h9.5M13.5 6.5 17 10l-3.5 3.5",
  destination: "M17 3.5h-6M17 3.5v13h-6M3 10h9.5M9 6.5l3.5 3.5L9 13.5",
  map: "M2.5 4h4.5v4H2.5zM2.5 12h4.5v4H2.5zM13 8h4.5v4H13zM7 6h1.5A1.5 1.5 0 0 1 10 7.5v5A1.5 1.5 0 0 1 8.5 14H7M10 10h3",
  pause: "M7 4.5v11M13 4.5v11",
  copying: "M10 3v9.5M6 9l4 4 4-4M3.5 16.5h13",
  help: "M10 18a8 8 0 1 0 0-16 8 8 0 0 0 0 16M7.8 7.8A2.3 2.3 0 1 1 10 10.7v.8M10 14.2v.1",
  minus: "M5 10h10",
  filter: "M3 4h14l-5.5 6.5V16l-3-1.5v-4z",
  key: "M7 12.5a4 4 0 1 0 0-8 4 4 0 0 0 0 8M10.5 9H17.5v3M14.5 9v2.5M7 8.4v.1",
  table: "M3 4h14v12H3zM3 8h14M3 12h14M8.5 8v8",
  shield: "M10 2.5 16.5 5v5c0 4-2.7 6.3-6.5 7.5C6.2 16.3 3.5 14 3.5 10V5z",
  token: "M4 7V4.5h2.5M16 7V4.5h-2.5M4 13v2.5h2.5M16 13v2.5h-2.5M7 10h6",
  sun: "M10 13.5a3.5 3.5 0 1 0 0-7 3.5 3.5 0 0 0 0 7M10 1.8v1.7M10 16.5v1.7M1.8 10h1.7M16.5 10h1.7M4.2 4.2l1.2 1.2M14.6 14.6l1.2 1.2M4.2 15.8l1.2-1.2M14.6 5.4l1.2-1.2",
  moon: "M16.5 12.2A7 7 0 0 1 7.8 3.5a7 7 0 1 0 8.7 8.7z",
  system: "M3 4h14v9H3zM7.5 16.5h5M10 13v3.5",
  eye: "M1.8 10S5 4.5 10 4.5 18.2 10 18.2 10 15 15.5 10 15.5 1.8 10 1.8 10M10 12.5a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5",
  database: "M10 7.5c3.6 0 6.5-1 6.5-2.3S13.6 3 10 3 3.5 4 3.5 5.2 6.4 7.5 10 7.5M3.5 5.2V15c0 1.2 2.9 2.2 6.5 2.2s6.5-1 6.5-2.2V5.2M3.5 10c0 1.3 2.9 2.3 6.5 2.3s6.5-1 6.5-2.3",
  inbox: "M3 11.5 5 4h10l2 7.5v5H3zM3 11.5h4l1 2h4l1-2h4",
  scale: "M10 3v14M6 17h8M4 5.5h12M4 5.5 2 11h4zM16 5.5 14 11h4z",
  user: "M10 10a3.5 3.5 0 1 0 0-7 3.5 3.5 0 0 0 0 7M3.5 17c.3-3.2 3-5 6.5-5s6.2 1.8 6.5 5",
} as const;

export type IconName = keyof typeof paths;

export function Icon({ name, size = 18 }: { name: IconName; size?: number }) {
  return (
    <svg className="icon" width={size} height={size} viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth={name === "activity" ? 2 : 1.7} strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d={paths[name]} />
    </svg>
  );
}
