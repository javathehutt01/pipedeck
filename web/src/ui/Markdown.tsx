import { type ReactNode, useMemo } from "react";
import { Code } from "./base";

/** inline entende só `código`, **negrito** e [texto](https://...). O resto é texto. */
function inline(text: string): ReactNode[] {
  return text.split(/(`[^`]+`|\*\*[^*]+\*\*|\[[^\]]+\]\(https?:\/\/[^)\s]+\))/g).map((part, i) => {
    if (part.startsWith("`") && part.length > 1) return <code key={i}>{part.slice(1, -1)}</code>;
    if (part.startsWith("**") && part.length > 3) return <strong key={i}>{part.slice(2, -2)}</strong>;
    const link = /^\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)$/.exec(part);
    return link ? <a key={i} href={link[2]} target="_blank" rel="noreferrer">{link[1]}</a> : part;
  });
}

type Block = { kind: "code" | "text" | "title"; text: string } | { kind: "ol" | "ul"; items: string[] };

function parse(source: string): Block[] {
  const blocks: Block[] = [];
  const lines = source.split("\n");
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!;
    if (line.trim().startsWith("```")) {
      const code: string[] = [];
      while (++i < lines.length && !lines[i]!.trim().startsWith("```")) code.push(lines[i]!);
      blocks.push({ kind: "code", text: code.join("\n").trim() });
      continue;
    }
    const item = /^\s*(?:([-*])|\d+[.)])\s+(.*)$/.exec(line);
    const last = blocks.at(-1);
    if (item) {
      const kind = item[1] ? "ul" : "ol";
      if (last?.kind === kind) last.items.push(item[2]!);
      else blocks.push({ kind, items: [item[2]!] });
    } else if (line.trim() === "") blocks.push({ kind: "text", text: "" });
    else if (line.startsWith("#")) blocks.push({ kind: "title", text: line.replace(/^#+\s*/, "") });
    else if (last?.kind === "text" && last.text !== "") last.text += ` ${line.trim()}`;
    else if (last && "items" in last) last.items[last.items.length - 1] += ` ${line.trim()}`;
    else blocks.push({ kind: "text", text: line.trim() });
  }
  return blocks.filter((b) => "items" in b || b.text !== "");
}

/** Markdown desenha as instruções curtas do catálogo. Ele cria elementos, nunca HTML vindo de fora. */
export function Markdown({ text }: { text: string }) {
  const blocks = useMemo(() => parse(text), [text]);
  let number = 0;
  return (
    <div className="prose">
      {blocks.map((b, i) => {
        if (!("items" in b)) {
          if (b.kind === "code") return <Code key={i} text={b.text} />;
          return b.kind === "title" ? <h3 key={i}>{b.text}</h3> : <p key={i}>{inline(b.text)}</p>;
        }
        if (b.kind === "ul") return <ul key={i}>{b.items.map((t, j) => <li key={j}>{inline(t)}</li>)}</ul>;
        // Um bloco de código no meio não recomeça a numeração.
        const start = number + 1;
        number += b.items.length;
        return <ol key={i} start={start}>{b.items.map((t, j) => <li key={j}>{inline(t)}</li>)}</ol>;
      })}
    </div>
  );
}
