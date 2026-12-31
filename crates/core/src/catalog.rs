//! O que existe para usar: tipos de conector e etapas. A tela monta os formulários a partir daqui.

use serde::{Deserialize, Serialize};
use ts_rs::TS;

use crate::model::Role;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    Text,
    Number,
    Password,
    /// Texto com várias linhas, como um certificado.
    Multiline,
    Select,
    Toggle,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, TS)]
pub struct Choice {
    pub value: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub help: Option<String>,
}

impl Choice {
    pub fn new(value: impl Into<String>, label: impl Into<String>) -> Self {
        Self { value: value.into(), label: label.into(), help: None }
    }
}

/// Um campo do formulário de um conector ou de uma opção do pipeline.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Field {
    pub name: String,
    pub label: String,
    pub kind: FieldKind,
    pub required: bool,
    /// O valor é cifrado e nunca volta para a tela.
    pub secret: bool,
    #[serde(default)]
    pub default: String,
    #[serde(default)]
    pub choices: Vec<Choice>,
    #[serde(default)]
    pub help: String,
    #[serde(default)]
    pub placeholder: String,
    /// O campo só aparece quando outro campo tem um destes valores.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub when: Option<When>,
    /// Vai para a parte "Avançado" do formulário, fechada por padrão.
    #[serde(default)]
    pub advanced: bool,
    /// O lado em que o campo vale. Vazio: os dois.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub role: Option<Role>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct When {
    pub field: String,
    pub values: Vec<String>,
}

impl Field {
    pub fn new(name: &str, label: &str, kind: FieldKind) -> Self {
        Self {
            name: name.into(),
            label: label.into(),
            kind,
            required: false,
            secret: false,
            default: String::new(),
            choices: Vec::new(),
            help: String::new(),
            placeholder: String::new(),
            when: None,
            advanced: false,
            role: None,
        }
    }
    pub fn text(name: &str, label: &str) -> Self {
        Self::new(name, label, FieldKind::Text)
    }
    pub fn number(name: &str, label: &str) -> Self {
        Self::new(name, label, FieldKind::Number)
    }
    pub fn toggle(name: &str, label: &str) -> Self {
        Self::new(name, label, FieldKind::Toggle).default("false")
    }
    pub fn secret(name: &str, label: &str) -> Self {
        Self { secret: true, ..Self::new(name, label, FieldKind::Password) }
    }
    pub fn select(name: &str, label: &str, choices: &[(&str, &str)]) -> Self {
        let choices = choices.iter().map(|(v, l)| Choice::new(*v, *l)).collect();
        Self { choices, ..Self::new(name, label, FieldKind::Select) }
    }
    #[must_use]
    pub fn required(mut self) -> Self {
        self.required = true;
        self
    }
    #[must_use]
    pub fn default(mut self, value: &str) -> Self {
        self.default = value.into();
        self
    }
    #[must_use]
    pub fn help(mut self, text: &str) -> Self {
        self.help = text.into();
        self
    }
    #[must_use]
    pub fn placeholder(mut self, text: &str) -> Self {
        self.placeholder = text.into();
        self
    }
    #[must_use]
    pub fn advanced(mut self) -> Self {
        self.advanced = true;
        self
    }
    #[must_use]
    pub fn when(mut self, field: &str, values: &[&str]) -> Self {
        self.when = Some(When { field: field.into(), values: values.iter().map(|v| (*v).into()).collect() });
        self
    }
    #[must_use]
    pub fn only(mut self, role: Role) -> Self {
        self.role = Some(role);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Database,
    Streaming,
    Files,
    Warehouse,
}

/// Um tipo de conector.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct DriverSpec {
    pub kind: String,
    pub label: String,
    pub category: Category,
    pub roles: Vec<Role>,
    /// Uma frase sobre o que ele lê e uma sobre o que ele grava.
    pub reads: String,
    pub writes: String,
    /// O que a leitura e a gravação garantem, sem exagero.
    pub source_guarantee: String,
    pub destination_guarantee: String,
    /// Como chamar o que atravessa: `tabela`, `coleção`, `tópico`, `pasta`.
    pub object_name: String,
    pub object_name_plural: String,
    pub fields: Vec<Field>,
    /// Opções que cada pipeline escolhe.
    pub source_options: Vec<Field>,
    pub destination_options: Vec<Field>,
    pub capabilities: Capabilities,
    /// O que preparar no sistema antes de conectar, em Markdown curto.
    pub source_setup: String,
    pub destination_setup: String,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, TS)]
pub struct Capabilities {
    /// Segue cada mudança pelo log do sistema.
    pub cdc: bool,
    /// Aceita o modo contínuo, por log ou por consulta repetida.
    pub continuous: bool,
    pub batch: bool,
    /// A leitura traz exclusões.
    pub reads_deletes: bool,
    pub writes_deletes: bool,
    /// Grava dados e posição na mesma transação.
    pub transactional: bool,
    /// Sabe apagar o que uma carga não trouxe.
    pub mirror_deletes: bool,
    /// Sabe listar chaves para a verificação.
    pub verify: bool,
}

/// Como a tela desenha um parâmetro de etapa.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ParamKind {
    /// Lista de colunas: `["nome", "email"]`.
    Columns,
    /// Coluna e valor: `{"nome": "trim"}`. Com `choices`, o valor sai de uma lista.
    Pairs,
    /// Lista de regras: `[{"column": "cpf", "rule": "cpf", "value": ""}]`.
    Rules,
    /// Expressão SQL que devolve um valor.
    Expression,
    /// Consulta SQL inteira.
    Sql,
    Text,
    Number,
    Select,
    Toggle,
    /// Prazo, como `24h`.
    Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Param {
    pub name: String,
    pub label: String,
    pub kind: ParamKind,
    pub required: bool,
    #[ts(type = "unknown")]
    #[serde(default)]
    pub default: serde_json::Value,
    #[serde(default)]
    pub choices: Vec<Choice>,
    #[serde(default)]
    pub help: String,
    #[serde(default)]
    pub placeholder: String,
    /// O parâmetro só vale quando outro tem um destes valores. A tela o esconde e não o envia nos outros casos.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub when: Option<When>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum StepGroup {
    Clean,
    Shape,
    Protect,
    Check,
}

/// Um tipo de etapa.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct StepSpec {
    pub kind: String,
    pub label: String,
    pub summary: String,
    pub group: StepGroup,
    pub params: Vec<Param>,
    /// Um antes e depois curto, para o catálogo.
    pub example_before: String,
    pub example_after: String,
    #[serde(default)]
    pub note: String,
}

/// Uma receita de etapas pronta.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Template {
    pub id: String,
    pub name: String,
    pub summary: String,
    /// Partes de nomes de coluna que a receita procura. `"$columns"` na configuração vira as colunas achadas.
    pub hints: Vec<String>,
    pub steps: Vec<TemplateStep>,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct TemplateStep {
    pub kind: String,
    #[ts(type = "Record<string, unknown>")]
    pub config: serde_json::Value,
}

/// Uma função para as expressões, com exemplo.
#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct FunctionSpec {
    pub name: String,
    pub signature: String,
    pub summary: String,
    pub example: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, TS)]
pub struct Catalog {
    pub drivers: Vec<DriverSpec>,
    pub steps: Vec<StepSpec>,
    pub templates: Vec<Template>,
    pub functions: Vec<FunctionSpec>,
}
