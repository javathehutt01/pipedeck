#!/usr/bin/env python3
"""Escreve o painel do Grafana e confere que cada métrica usada existe no código.

    scripts/dashboard.py           escreve deploy/chart/files/dashboard.json
    scripts/dashboard.py --check   falha se o arquivo está velho ou se uma métrica do painel ou dos alertas não existe
"""

import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
DASHBOARD = ROOT / "deploy/chart/files/dashboard.json"
ALERTS = ROOT / "deploy/chart/files/alerts.yaml"

SOURCE = {"type": "prometheus", "uid": "${datasource}"}
CHOSEN = 'pipeline=~"$pipeline"'
GREEN, YELLOW, RED, GREY = "green", "yellow", "red", "text"
OUTCOMES = {"delivered": "entregues", "filtered": "filtrados", "duplicated": "duplicados", "rejected": "recusados"}
FAILURES = {"unavailable": "fora do ar", "denied": "sem permissão", "invalid": "configuração", "data": "dado recusado",
            "not_found": "não existe", "position_lost": "posição perdida", "fenced": "outro worker assumiu", "internal": "erro interno"}
COLORS = {"entregues": GREEN, "filtrados": "blue", "duplicados": "purple", "recusados": RED}

panels = []
_x = _y = _row = 0


def add(kind, title, height, width, queries, description, unit="short", defaults=None, options=None, overrides=(), instant=False):
    """Põe um painel ao lado do anterior, em uma grade de 24 colunas."""
    global _x, _y, _row
    if _x + width > 24:
        _x, _y, _row = 0, _y + _row, 0
    panel = {
        "id": len(panels) + 1,
        "type": kind,
        "title": title,
        "description": description,
        "datasource": SOURCE,
        "gridPos": {"x": _x, "y": _y, "w": width, "h": height},
        "fieldConfig": {"defaults": {"unit": unit, **(defaults or {})}, "overrides": list(overrides)},
        "options": options or {},
    }
    if queries:
        panel["targets"] = [
            {"refId": chr(65 + i), "datasource": SOURCE, "expr": expr, "legendFormat": legend, "instant": instant, "range": not instant}
            for i, (expr, legend) in enumerate(queries)
        ]
    panels.append(panel)
    _x, _row = _x + width, max(_row, height)
    return panel


def section(title):
    global _x, _y, _row
    _x, _y, _row = 0, _y + _row, 0
    panels.append({"id": len(panels) + 1, "type": "row", "title": title, "collapsed": False, "panels": [],
                   "gridPos": {"x": 0, "y": _y, "w": 24, "h": 1}})
    _y += 1


def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": color, "value": value} for value, color in pairs]}


def stat(title, expr, description, thresholds, unit="short", empty="0"):
    add("stat", title, 4, 4, [(expr, "")], description, unit, instant=True,
        defaults={"thresholds": thresholds, "color": {"mode": "thresholds"}, "noValue": empty, "decimals": 0},
        options={"colorMode": "value", "graphMode": "none", "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}})


def series(title, queries, description, unit="short", width=12, stacked=False, colors=None, maximum=None, empty=None):
    custom = {"lineWidth": 2, "fillOpacity": 25 if stacked else 8, "showPoints": "never", "spanNulls": False,
              "stacking": {"mode": "normal" if stacked else "none", "group": "A"}}
    defaults = {"custom": custom, "min": 0, "color": {"mode": "palette-classic"}}
    if maximum is not None:
        defaults["max"] = maximum
    if empty:
        defaults["noValue"] = empty
    overrides = [{"matcher": {"id": "byName", "options": name},
                  "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}
                 for name, color in (colors or {}).items()]
    add("timeseries", title, 8, width, queries, description, unit, defaults, overrides=overrides,
        options={"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi", "sort": "desc"}})


# Cada réplica do servidor mostra os mesmos números do banco de estado. Por isso "max", e nunca "sum", entre elas.
def in_phase(names):
    return f'max by (pipeline) (pipedeck_pipeline_phase{{{CHOSEN}, phase=~"{names}"}})'


def rate_of(outcome):
    return f'max by (pipeline) (rate(pipedeck_pipeline_records_total{{{CHOSEN}, outcome="{outcome}"}}[$__rate_interval]))'


def named(names, query):
    """Uma consulta por valor de rótulo, para a legenda sair em português."""
    return [(query(value), "{{pipeline}}: " + name) for value, name in names.items()]


def phase_time(phase):
    chosen = f'{CHOSEN}, phase="{phase}"'
    return (f"sum by (pipeline) (rate(pipedeck_phase_seconds_sum{{{chosen}}}[$__rate_interval]))"
            f" / sum by (pipeline) (rate(pipedeck_phase_seconds_count{{{chosen}}}[$__rate_interval]))")


def build():
    stat("Pipelines rodando", f"count({in_phase('running|copying')})",
         "Seguem as mudanças ou fazem uma carga agora.", steps((None, GREEN)))
    stat("Precisam de você", f"count({in_phase('failed')})",
         "Pararam por um erro que não passa sozinho.", steps((None, GREEN), (1, RED)))
    stat("Maior atraso", f"max(pipedeck_pipeline_lag_seconds{{{CHOSEN}}})",
         "A idade da mudança mais antiga que ainda não chegou.", steps((None, GREEN), (60, YELLOW), (600, RED)), "s", "sem atraso")
    stat("Fila de erros", f"sum(max by (pipeline) (pipedeck_dead_letters{{{CHOSEN}}}))",
         "Registros que não chegaram ao destino e esperam uma decisão.", steps((None, GREEN), (1, YELLOW)))
    stat("Workers no ar", 'max(pipedeck_workers{state="online"})', "Workers que renovam a posse em dia.", steps((None, RED), (1, GREEN)))
    stat("Vagas livres", "sum(pipedeck_worker_capacity) - sum(pipedeck_worker_pipelines)",
         "Quantos pipelines ainda cabem nos workers.", steps((None, RED), (1, YELLOW), (2, GREEN)))

    section("Dados")
    series("Registros por segundo", [(rate_of("delivered"), "{{pipeline}}")], "O que chegou ao destino, por pipeline.", "ops")
    series("Atraso", [(f"max by (pipeline) (pipedeck_pipeline_lag_seconds{{{CHOSEN}}})", "{{pipeline}}")],
           "Quanto tempo o destino está atrás da origem.", "s")
    series("Destino de cada registro lido",
           # Uma conta em zero ficaria desenhada em cima da pilha, como se todo registro fosse recusado.
           [(f"sum({rate_of(outcome)})" + ("" if outcome == "delivered" else " > 0"), label) for outcome, label in OUTCOMES.items()],
           "Todo registro lido termina em uma destas contas.", "ops", stacked=True, colors=COLORS)
    series("Fila de erros", [(f"max by (pipeline) (pipedeck_dead_letters{{{CHOSEN}}})", "{{pipeline}}")],
           "Registros à espera de reenvio ou descarte.")

    # Estas vêm do motor de cada worker. Só um worker roda cada pipeline, então aqui a soma está certa.
    series("Tempo de cada fase", named({"transform": "etapas", "write": "gravação"}, phase_time),
           "Tempo médio de um lote nas etapas e de uma entrega gravada no destino.", "s")
    series("Bytes por segundo", named(
        {"read": "lidos", "written": "gravados"},
        lambda direction: f'sum by (pipeline) (rate(pipedeck_bytes_total{{{CHOSEN}, direction="{direction}"}}[$__rate_interval]))'),
           "Lidos são os que saíram da origem, e gravados são os que o destino recebeu.", "Bps")

    section("Pipelines")
    # Um pipeline tem uma situação por vez, então o "or" devolve uma linha só, com o número dela.
    phase_number = " or ".join(f"{in_phase(name)} * {number}" for name, (number, _, _) in PHASES.items())
    add("state-timeline", "Situação", 8, 24, [(phase_number, "{{pipeline}}")],
        "A situação de cada pipeline ao longo do tempo.",
        defaults={"custom": {"fillOpacity": 80, "lineWidth": 0}, "color": {"mode": "fixed", "fixedColor": GREY},
                  "mappings": [{"type": "value", "options": {str(n): {"text": text, "color": color, "index": n}
                                                              for n, text, color in PHASES.values()}}]},
        options={"mergeValues": True, "showValue": "auto", "rowHeight": 0.8, "legend": {"showLegend": False, "displayMode": "list", "placement": "bottom"}})
    series("Falhas por hora", named(
        FAILURES, lambda kind: f'sum by (pipeline) (increase(pipedeck_pipeline_failures_total{{{CHOSEN}, kind="{kind}"}}[1h])) > 0'),
           "Inclui as falhas passageiras, que o Pipedeck tenta de novo sozinho.", empty="Nenhuma falha")
    series("Cargas por hora", named(
        {"done": "terminadas", "failed": "com erro"},
        lambda state: f'sum by (pipeline) (increase(pipedeck_loads_total{{{CHOSEN}, state="{state}"}}[1h]))'),
           "Quantas cargas terminaram e quantas pararam por um erro.", empty="Nenhuma carga")

    section("Pipedeck")
    series("Ocupação dos workers", [("sum by (instance) (pipedeck_worker_pipelines) / sum by (instance) (pipedeck_worker_capacity)", "{{instance}}")],
           "Perto de 100%, um worker que cai deixa pipelines na fila.", "percentunit", 8, maximum=1)
    series("Respostas da API", [("sum by (status) (rate(pipedeck_http_request_seconds_count[$__rate_interval]))", "{{status}}")],
           "Pedidos por segundo, por código de resposta.", "reqps", 8, stacked=True)
    series("Tempo de resposta da API", [(f"histogram_quantile({q}, sum by (le) (rate(pipedeck_http_request_seconds_bucket[$__rate_interval])))", name)
                                        for q, name in ((0.5, "metade"), (0.95, "95%"), (0.99, "99%"))],
           "Metade, 95% e 99% dos pedidos respondem em até este tempo.", "s", 8)

    return {
        "uid": "pipedeck",
        "title": "Pipedeck",
        "description": "Gerado por scripts/dashboard.py.",
        "tags": ["pipedeck"],
        "schemaVersion": 41,
        "version": 1,
        "editable": True,
        "graphTooltip": 1,
        "refresh": "30s",
        "time": {"from": "now-6h", "to": "now"},
        "templating": {"list": [
            {"name": "datasource", "label": "Fonte", "type": "datasource", "query": "prometheus", "current": {}},
            {"name": "pipeline", "label": "Pipeline", "type": "query", "datasource": SOURCE, "refresh": 2, "sort": 1,
             "query": {"query": "label_values(pipedeck_pipeline_phase, pipeline)", "refId": "pipeline"},
             "definition": "label_values(pipedeck_pipeline_phase, pipeline)",
             "multi": True, "includeAll": True, "allValue": ".*", "current": {"text": "All", "value": "$__all"}},
        ]},
        "panels": panels,
    }


PHASES = {
    "stopped": (1, "Parado", GREY), "queued": (2, "Na fila", YELLOW), "starting": (3, "Começando", "blue"),
    "copying": (4, "Copiando", "blue"), "running": (5, "Rodando", GREEN), "idle": (6, "Em espera", "semi-dark-green"),
    "retrying": (7, "Tentando de novo", YELLOW), "failed": (8, "Parou por erro", RED), "stopping": (9, "Parando", GREY),
}


def missing(text):
    """As métricas citadas no texto que nenhum crate escreve."""
    code = "\n".join(p.read_text() for p in ROOT.glob("crates/*/src/**/*.rs"))
    exists = set(re.findall(r'"(pipedeck_[a-z_]+)"', code)) | set(re.findall(r"# TYPE (pipedeck_[a-z_]+) ", code))
    used = {re.sub(r"_(bucket|count|sum)$", "", name) for name in re.findall(r"pipedeck_[a-z_]+", text)}
    return sorted(used - exists)


def main():
    text = json.dumps(build(), ensure_ascii=False, indent=2) + "\n"
    if sys.argv[1:] != ["--check"]:
        DASHBOARD.write_text(text)
        print(f"{DASHBOARD.relative_to(ROOT)}: {len(panels)} painéis")
        return 0
    failures = [f"a métrica {name} não existe no código" for name in missing(text + ALERTS.read_text())]
    if DASHBOARD.read_text() != text:
        failures.append("deploy/chart/files/dashboard.json está velho. Rode scripts/dashboard.py")
    for failure in failures:
        print(f"erro: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
