//! O catálogo de etapas e de receitas que a tela mostra.

use pipedeck_core::catalog::{Choice, Param, ParamKind, StepGroup, StepSpec, Template, TemplateStep, When};
use serde_json::{Value, json};

use crate::steps::convert::Kind;

fn param(name: &str, label: &str, kind: ParamKind) -> Param {
    Param {
        name: name.into(),
        label: label.into(),
        kind,
        required: false,
        default: Value::Null,
        choices: Vec::new(),
        help: String::new(),
        placeholder: String::new(),
        when: None,
    }
}

/// Os ajustes de um parâmetro, em uma linha.
trait Tune: Sized {
    fn required(self) -> Self;
    fn help(self, text: &str) -> Self;
    fn starts(self, value: Value) -> Self;
    fn hint(self, text: &str) -> Self;
    fn when(self, field: &str, value: &str) -> Self;
    fn among<'a>(self, choices: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self;
}

impl Tune for Param {
    fn required(mut self) -> Self {
        self.required = true;
        self
    }
    fn help(mut self, text: &str) -> Self {
        self.help = text.into();
        self
    }
    fn starts(mut self, value: Value) -> Self {
        self.default = value;
        self
    }
    fn hint(mut self, text: &str) -> Self {
        self.placeholder = text.into();
        self
    }
    fn when(mut self, field: &str, value: &str) -> Self {
        self.when = Some(When { field: field.into(), values: vec![value.into()] });
        self
    }
    fn among<'a>(mut self, choices: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        self.choices = choices.into_iter().map(|(v, l)| Choice::new(v, l)).collect();
        self
    }
}

fn step(
    kind: &str,
    label: &str,
    group: StepGroup,
    summary: &str,
    (before, after): (&str, &str),
    params: Vec<Param>,
) -> StepSpec {
    StepSpec {
        kind: kind.into(),
        label: label.into(),
        summary: summary.into(),
        group,
        params,
        example_before: before.into(),
        example_after: after.into(),
        note: String::new(),
    }
}

fn noted(mut spec: StepSpec, note: &str) -> StepSpec {
    spec.note = note.into();
    spec
}

fn missing() -> Param {
    param("missing", "Coluna que falta", ParamKind::Select)
        .among([("error", "Recusar o registro"), ("null", "Tratar como vazia")])
        .starts(json!("error"))
        .help("Só importa em origens em que cada registro pode ter colunas diferentes.")
}

fn emit_delete() -> Param {
    param("emit_delete", "Apagar no destino o que deixou de atender", ParamKind::Toggle)
        .starts(json!(true))
        .help("Sem isso, uma linha que mudou e saiu do filtro fica no destino com o valor antigo.")
}

/// As etapas, na ordem em que a tela mostra.
pub fn steps() -> Vec<StepSpec> {
    use ParamKind::{Columns, Duration, Expression, Number, Pairs, Rules, Select, Sql, Text, Toggle};
    let cleanups = crate::steps::cleanups();
    vec![
        step(
            "dedup",
            "Remover duplicados",
            StepGroup::Clean,
            "Descarta um registro igual ao último da mesma chave.",
            ("id 1, pago\nid 1, pago", "id 1, pago"),
            vec![
                param("mode", "Comparar por", Select)
                    .among([("key", "Chave e conteúdo"), ("event", "Identificador do evento")])
                    .starts(json!("key"))
                    .help("Por chave, um valor que volta ao antigo ainda passa. Por evento, só o primeiro passa."),
                param("columns", "Colunas do identificador", Columns)
                    .required()
                    .when("mode", "event")
                    .help("O que nunca se repete entre dois eventos, como o número da mensagem."),
                param("ignore", "Colunas a ignorar", Columns)
                    .when("mode", "key")
                    .help("Uma mudança só nestas colunas não conta."),
                param("window", "Memória", Duration)
                    .starts(json!("24h"))
                    .hint("24h")
                    .help("Por quanto tempo lembrar de cada chave. A memória guarda até 500 mil chaves."),
            ],
        ),
        step(
            "normalize",
            "Limpar texto",
            StepGroup::Clean,
            "Ajusta espaços, acentos, CPF, CNPJ, CEP, telefone e números brasileiros.",
            ("529.982.247-25", "52998224725"),
            vec![
                param("columns", "Colunas", Pairs)
                    .required()
                    .among(cleanups)
                    .help("Um valor que não serve, como um CPF inválido, vai para a fila de erros."),
            ],
        ),
        step(
            "default",
            "Preencher vazios",
            StepGroup::Clean,
            "Coloca um valor padrão onde a coluna está vazia.",
            ("status vazio", "status novo"),
            vec![param("columns", "Coluna e valor", Pairs).required().help("O valor segue o tipo da coluna.")],
        ),
        step(
            "cast",
            "Converter tipo",
            StepGroup::Shape,
            "Muda o tipo de uma coluna. Uma conversão que perderia dado vai para a fila de erros.",
            ("\"10.50\" em texto", "10.50 em decimal"),
            vec![param("columns", "Colunas", Pairs).required().among(Kind::CHOICES)],
        ),
        step(
            "rename",
            "Renomear colunas",
            StepGroup::Shape,
            "Troca o nome de uma coluna, também na chave.",
            ("nm_cli", "nome"),
            vec![param("columns", "De e para", Pairs).required()],
        ),
        step(
            "select",
            "Selecionar colunas",
            StepGroup::Shape,
            "Mantém só algumas colunas ou remove outras.",
            ("id, nome, senha", "id, nome"),
            vec![
                param("mode", "Ação", Select)
                    .among([("keep", "Manter só estas"), ("drop", "Remover estas")])
                    .starts(json!("keep")),
                param("columns", "Colunas", Columns).required(),
            ],
        ),
        noted(
            step(
                "flatten",
                "Desaninhar documento",
                StepGroup::Shape,
                "Transforma os campos de um JSON em colunas.",
                ("endereco {cidade, uf}", "endereco_cidade, endereco_uf"),
                vec![
                    param("columns", "Colunas JSON", Columns).help("Vazio usa todas as colunas JSON."),
                    param("separator", "Separador", Text).starts(json!("_")),
                ],
            ),
            "Cada campo vira texto, e uma lista continua em JSON. Use Converter tipo depois, se precisar.",
        ),
        step(
            "compute",
            "Calcular coluna",
            StepGroup::Shape,
            "Cria uma coluna a partir de outras com uma expressão.",
            ("preco 10, quantidade 3", "total 30"),
            vec![
                param("column", "Coluna nova", Text).required().hint("total"),
                param("expression", "Expressão", Expression).required().hint("preco * quantidade"),
                param("type", "Tipo", Select)
                    .among([("auto", "O tipo da conta")].into_iter().chain(Kind::CHOICES))
                    .starts(json!("auto"))
                    .help("Um decimal arredonda a conta para as casas dele."),
                missing(),
            ],
        ),
        noted(
            step(
                "schema",
                "Definir esquema",
                StepGroup::Shape,
                "Dá um tipo fixo a cada coluna e diz o que fazer com as outras.",
                ("{\"id\": \"7\", \"x\": 1}", "id 7 em inteiro"),
                vec![
                    param("columns", "Colunas e tipos", Pairs).required().among(Kind::CHOICES),
                    param("extras", "Coluna fora da lista", Select)
                        .among([("reject", "Recusar o registro"), ("json", "Guardar em _extras")])
                        .starts(json!("reject")),
                ],
            ),
            "Use em origens sem tipos, como MongoDB, Kafka e arquivos.",
        ),
        noted(
            step(
                "sql",
                "Consulta SQL",
                StepGroup::Shape,
                "Escolhe, calcula e filtra em uma consulta só.",
                ("id, nome, uf", "id, NOME"),
                vec![
                    param("sql", "Consulta", Sql)
                        .required()
                        .hint("SELECT id, upper(nome) AS nome FROM input WHERE uf = 'PE'"),
                    missing(),
                    emit_delete(),
                ],
            ),
            "A tabela se chama input. Cada linha é tratada sozinha: junção, soma, ordem e limite não valem.",
        ),
        noted(
            step(
                "mask",
                "Mascarar dado pessoal",
                StepGroup::Protect,
                "Esconde o valor antes de ele chegar ao destino.",
                ("529.982.247-25", "**********7-25"),
                vec![
                    param("columns", "Colunas", Columns).required(),
                    param("method", "Método", Select)
                        .among([
                            ("hmac", "Código fixo (permite cruzar)"),
                            ("partial", "Mostrar só o fim"),
                            ("redact", "Trocar por ***"),
                        ])
                        .starts(json!("hmac")),
                    param("keep_last", "Caracteres visíveis", Number)
                        .starts(json!(4))
                        .when("method", "partial")
                        .help("Um valor mais curto some inteiro."),
                ],
            ),
            "Um registro recusado fica na fila de erros como saiu da origem, sem máscara.",
        ),
        step(
            "filter",
            "Filtrar registros",
            StepGroup::Check,
            "Deixa passar só o que atende a uma condição.",
            ("pago\ncancelado", "pago"),
            vec![
                param("expression", "Condição", Expression).required().hint("status = 'pago' AND valor > 10"),
                missing(),
                emit_delete(),
            ],
        ),
        step(
            "validate",
            "Validar regras",
            StepGroup::Check,
            "Manda para a fila de erros o registro que quebra uma regra.",
            ("email sem @", "na fila de erros"),
            vec![
                param("rules", "Regras", Rules)
                    .required()
                    .among([
                        ("required", "É obrigatória"),
                        ("cpf", "É um CPF válido"),
                        ("cnpj", "É um CNPJ válido"),
                        ("email", "É um e-mail"),
                        ("regex", "Segue o padrão"),
                        ("range", "Fica no intervalo"),
                        ("in", "Está na lista"),
                    ])
                    .help("O intervalo é como 0..100. A lista separa os valores com vírgula."),
            ],
        ),
        step(
            "metadata",
            "Adicionar metadados",
            StepGroup::Check,
            "Grava de onde o registro veio, a hora e uma soma de verificação.",
            ("id 1", "id 1, _pipedeck_source, _pipedeck_ts"),
            vec![
                param("source", "Lugar na origem", Toggle).starts(json!(true)),
                param("time", "Hora da mudança", Toggle).starts(json!(true)),
                param("checksum", "Soma de verificação", Toggle).starts(json!(true)),
            ],
        ),
    ]
}

pub fn templates() -> Vec<Template> {
    let template = |id: &str, name: &str, summary: &str, hints: &[&str], steps: Vec<(&str, Value)>| Template {
        id: id.into(),
        name: name.into(),
        summary: summary.into(),
        hints: hints.iter().map(|h| (*h).into()).collect(),
        steps: steps.into_iter().map(|(kind, config)| TemplateStep { kind: kind.into(), config }).collect(),
    };
    vec![
        template("mirror", "Cópia exata", "Copia sem transformar.", &[], vec![]),
        template(
            "no-repeats",
            "Sem duplicados",
            "Descarta registros iguais aos anteriores.",
            &[],
            vec![("dedup", json!({"mode": "key", "window": "24h"}))],
        ),
        template(
            "personal-data",
            "Dados pessoais protegidos",
            "Troca CPF, e-mail, telefone e nome por um código fixo.",
            &["cpf", "cnpj", "email", "e_mail", "telefone", "celular", "nome", "name", "phone", "documento", "rg"],
            vec![("mask", json!({"columns": "$columns", "method": "hmac"}))],
        ),
        template(
            "cleanup",
            "Limpeza de textos",
            "Tira espaços das pontas e registros duplicados.",
            &["nome", "email", "cidade", "endereco", "descricao", "name", "city", "address"],
            vec![
                ("normalize", json!({"columns": {"$columns": "trim"}})),
                ("dedup", json!({"mode": "key", "window": "24h"})),
            ],
        ),
        template(
            "traceable",
            "Com metadados",
            "Grava origem, hora e soma de verificação em cada linha.",
            &[],
            vec![("metadata", json!({"source": true, "time": true, "checksum": true}))],
        ),
    ]
}

#[cfg(test)]
mod tests {
    use pipedeck_core::model::Step;

    use super::*;

    /// Uma configuração completa, como a tela a monta. `picked` troca um parâmetro, e o que depende dele acompanha.
    fn sample(spec: &StepSpec, picked: Option<(&str, Value)>) -> Value {
        let mut map: serde_json::Map<String, Value> = picked.into_iter().map(|(k, v)| (k.into(), v)).collect();
        for p in &spec.params {
            let off = |w: &When| {
                let start = || spec.params.iter().find(|o| o.name == w.field).map(|o| &o.default);
                let value = map.get(&w.field).or_else(start).and_then(Value::as_str);
                !w.values.iter().any(|v| Some(v.as_str()) == value)
            };
            if map.contains_key(&p.name) || p.when.as_ref().is_some_and(off) {
                continue;
            }
            let value = match p.kind {
                _ if !p.default.is_null() => p.default.clone(),
                _ if !p.required => continue,
                ParamKind::Columns => json!(["a"]),
                ParamKind::Pairs => json!({"a": p.choices.first().map_or("b", |c| c.value.as_str())}),
                ParamKind::Rules => json!([{"column": "a", "rule": "required", "value": ""}]),
                ParamKind::Text => json!("b"),
                _ => json!(p.placeholder),
            };
            map.insert(p.name.clone(), value);
        }
        map.into()
    }

    #[test]
    fn todo_parametro_do_catalogo_existe_na_etapa() {
        for spec in steps() {
            let step = |config| Step {
                id: "s".into(),
                kind: spec.kind.clone(),
                streams: vec![],
                on_error: Default::default(),
                enabled: true,
                config,
            };
            let config = sample(&spec, None);
            let read = crate::steps::config::parse(&step(config.clone()));
            assert!(read.is_ok(), "{}: {:?}", spec.kind, read.err());
            let mut wrong = config;
            wrong["nao_existe"] = json!(1);
            assert!(crate::steps::config::parse(&step(wrong)).is_err(), "{}", spec.kind);
            for p in spec.params.iter().filter(|p| matches!(p.kind, ParamKind::Pairs | ParamKind::Select)) {
                for choice in &p.choices {
                    let value = match p.kind {
                        ParamKind::Pairs => json!({"a": choice.value}),
                        _ => json!(choice.value),
                    };
                    let config = sample(&spec, Some((&p.name, value)));
                    let read = crate::steps::config::parse(&step(config));
                    assert!(read.is_ok(), "{} {}: {:?}", spec.kind, choice.value, read.err());
                }
            }
        }
    }

    #[test]
    fn as_receitas_usam_etapas_que_existem() {
        for template in templates() {
            for step in template.steps {
                assert!(steps().iter().any(|s| s.kind == step.kind), "{}", template.id);
            }
        }
    }
}
