//! Funções próprias para as expressões, e a lista que a tela sugere.

use std::sync::Arc;

use datafusion::{
    arrow::{
        array::{Array, ArrayRef, AsArray, BooleanArray, StringArray},
        datatypes::DataType,
    },
    common::{DataFusionError, Result, cast::as_string_array},
    logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf},
};
use pipedeck_core::catalog::FunctionSpec;

use super::{json, text};

/// Uma função de um texto. Um valor vazio continua vazio.
fn unary(name: &'static str, returns: DataType, f: fn(&StringArray) -> ArrayRef) -> ScalarUDF {
    let run = move |args: &[ColumnarValue]| -> Result<ColumnarValue> {
        let scalar = matches!(args[0], ColumnarValue::Scalar(_));
        let array = args[0].to_array(1)?;
        let out = f(as_string_array(&array)?);
        if scalar {
            return Ok(ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(out))
    };
    create_udf(name, vec![DataType::Utf8], returns, Volatility::Immutable, Arc::new(run))
}

macro_rules! text_function {
    ($name:literal, $f:expr) => {
        unary($name, DataType::Utf8, |a| Arc::new(a.iter().map(|v| v.and_then($f)).collect::<StringArray>()))
    };
}
macro_rules! test_function {
    ($name:literal, $f:expr) => {
        unary($name, DataType::Boolean, |a| Arc::new(a.iter().map(|v| v.map($f)).collect::<BooleanArray>()))
    };
}

/// `campo_json(documento, 'endereco.cidade')`: o valor em texto, ou vazio quando o caminho não existe.
fn json_field() -> ScalarUDF {
    let run = |args: &[ColumnarValue]| -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(args)?;
        let (documents, paths) = (arrays[0].as_string::<i32>(), arrays[1].as_string::<i32>());
        let mut out = Vec::with_capacity(documents.len());
        for (document, path) in documents.iter().zip(paths.iter()) {
            let Some((document, path)) = document.zip(path) else {
                out.push(None);
                continue;
            };
            let found = json::lookup(document, path)
                .map_err(|()| DataFusionError::Execution("o texto não é um JSON válido".into()))?;
            out.push(found);
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    };
    let types = vec![DataType::Utf8, DataType::Utf8];
    create_udf("campo_json", types, DataType::Utf8, Volatility::Immutable, Arc::new(run))
}

pub fn all() -> Vec<ScalarUDF> {
    vec![
        test_function!("cpf_valido", |v| text::cpf(v).is_some()),
        test_function!("cnpj_valido", |v| text::cnpj(v).is_some()),
        test_function!("email_valido", text::is_email),
        text_function!("formata_cpf", text::format_cpf),
        text_function!("formata_cnpj", text::format_cnpj),
        text_function!("so_digitos", |v| Some(text::digits(v))),
        text_function!("sem_acentos", |v| Some(text::without_accents(v))),
        text_function!("numero_br", |v| text::decimal_br(v).filter(|n| !n.is_empty())),
        json_field(),
    ]
}

/// As funções que a tela sugere: as daqui e as mais úteis do DataFusion.
pub fn specs() -> Vec<FunctionSpec> {
    let spec = |(name, signature, summary, example): &(&str, &str, &str, &str)| FunctionSpec {
        name: (*name).into(),
        signature: (*signature).into(),
        summary: (*summary).into(),
        example: (*example).into(),
    };
    SPECS.iter().map(spec).collect()
}

const SPECS: [(&str, &str, &str, &str); 24] = [
    ("cpf_valido", "cpf_valido(texto)", "Diz se o CPF é válido, com ou sem pontuação.", "cpf_valido(documento)"),
    (
        "cnpj_valido",
        "cnpj_valido(texto)",
        "Diz se o CNPJ é válido, inclusive o que tem letras.",
        "cnpj_valido(documento)",
    ),
    ("email_valido", "email_valido(texto)", "Diz se o texto parece um e-mail.", "email_valido(email)"),
    ("formata_cpf", "formata_cpf(texto)", "Põe pontos e traço. Um CPF inválido vira vazio.", "formata_cpf(documento)"),
    (
        "formata_cnpj",
        "formata_cnpj(texto)",
        "Põe pontos, barra e traço. Um CNPJ inválido vira vazio.",
        "formata_cnpj(documento)",
    ),
    ("so_digitos", "so_digitos(texto)", "Tira tudo o que não é dígito.", "so_digitos(telefone)"),
    ("sem_acentos", "sem_acentos(texto)", "Tira os acentos.", "sem_acentos(cidade) = 'Sao Paulo'"),
    (
        "numero_br",
        "numero_br(texto)",
        "Troca 1.234,56 por 1234.56. Um texto que não é número vira vazio.",
        "CAST(numero_br(preco) AS DECIMAL(12, 2))",
    ),
    (
        "campo_json",
        "campo_json(json, caminho)",
        "Pega um valor de dentro de um JSON.",
        "campo_json(cliente, 'endereco.cidade')",
    ),
    ("coalesce", "coalesce(a, b, ...)", "O primeiro valor que não está vazio.", "coalesce(apelido, nome)"),
    (
        "nullif",
        "nullif(a, b)",
        "Vazio quando os dois são iguais. Evita a divisão por zero.",
        "total / nullif(quantidade, 0)",
    ),
    (
        "CASE",
        "CASE WHEN condição THEN a ELSE b END",
        "Escolhe um valor por uma condição.",
        "CASE WHEN valor > 100 THEN 'alto' ELSE 'baixo' END",
    ),
    ("CAST", "CAST(valor AS tipo)", "Troca o tipo do valor.", "CAST(codigo AS BIGINT)"),
    ("upper", "upper(texto)", "Letras maiúsculas.", "upper(uf)"),
    ("lower", "lower(texto)", "Letras minúsculas.", "lower(email)"),
    ("trim", "trim(texto)", "Tira espaços das pontas.", "trim(nome)"),
    ("concat", "concat(a, b, ...)", "Junta textos.", "concat(nome, ' ', sobrenome)"),
    (
        "substr",
        "substr(texto, início, tamanho)",
        "Um pedaço do texto. O primeiro caractere é o 1.",
        "substr(cep, 1, 5)",
    ),
    ("replace", "replace(texto, de, para)", "Troca um pedaço do texto.", "replace(codigo, '-', '')"),
    (
        "split_part",
        "split_part(texto, separador, posição)",
        "Uma parte do texto. A primeira é a 1.",
        "split_part(email, '@', 2)",
    ),
    ("regexp_like", "regexp_like(texto, padrão)", "Diz se o texto segue um padrão.", "regexp_like(placa, '^[A-Z]{3}')"),
    ("round", "round(número, casas)", "Arredonda.", "round(preco * 1.1, 2)"),
    (
        "date_trunc",
        "date_trunc(parte, data)",
        "Corta uma data no dia, no mês ou no ano.",
        "date_trunc('month', criado_em)",
    ),
    ("date_part", "date_part(parte, data)", "Um pedaço da data, como o ano.", "date_part('year', criado_em)"),
];
