//! Expressões em SQL, compiladas uma vez por esquema e aplicadas lote a lote.

use std::sync::{Arc, LazyLock};

use arrow::{
    array::{Array, ArrayRef, RecordBatch, new_null_array},
    compute::concat,
    datatypes::{DataType, SchemaRef},
    error::ArrowError,
};
use datafusion::{
    common::{
        DFSchema, DataFusionError, SchemaError,
        tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion},
    },
    config::Dialect,
    execution::{context::SessionState, session_state::SessionStateBuilder},
    logical_expr::{Expr, ExprSchemable, Operator, binary_expr, lit},
    physical_expr::PhysicalExpr,
    physical_plan::expressions::BinaryExpr,
    prelude::SessionConfig,
    sql::sqlparser::{
        ast::{Expr as SqlExpr, ExprWithAlias, visit_expressions},
        dialect::PostgreSqlDialect,
        tokenizer::{Token, Tokenizer},
    },
};
use pipedeck_core::{Error, Result};

use super::{convert::Failures, functions};

/// As funções e as regras de planejamento. Montar isto custa caro, e por isso há um só para o processo.
pub(super) static PLANNER: LazyLock<SessionState> = LazyLock::new(|| {
    let mut config = SessionConfig::new().with_target_partitions(1);
    let options = config.options_mut();
    // `0.1` é um decimal exato, e não um número com ponto flutuante.
    options.sql_parser.parse_float_as_decimal = true;
    // O nome de uma coluna vale como a origem escreveu, sem virar minúscula.
    options.sql_parser.enable_ident_normalization = false;
    options.sql_parser.map_string_types_to_utf8view = false;
    options.sql_parser.collect_spans = false;
    let mut state = SessionStateBuilder::new().with_config(config).with_default_features().build();
    for function in functions::all() {
        // Os nomes daqui não existem no DataFusion, e um teste confere cada um.
        _ = datafusion::execution::FunctionRegistry::register_udf(&mut state, Arc::new(function));
    }
    state
});

const FIX_EXPRESSION: &str =
    "Confira a expressão. Um texto vai entre aspas simples, e um nome com espaço, entre aspas duplas.";

/// Os nomes de coluna que o texto usa, sem precisar do esquema.
pub fn column_names(sql: &str) -> Result<Vec<String>> {
    let parsed = parse(sql)?;
    let mut names = Vec::new();
    _ = visit_expressions(&parsed.expr, |e: &SqlExpr| {
        let name = match e {
            SqlExpr::Identifier(ident) => Some(&ident.value),
            SqlExpr::CompoundIdentifier(parts) => parts.last().map(|p| &p.value),
            _ => None,
        };
        if let Some(name) = name.filter(|n| !names.contains(*n)) {
            names.push(name.clone());
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    Ok(names)
}

/// Quantas operações cabem em uma expressão. Cada uma vira um nível, e o planejador desce por eles com a pilha: uma
/// conta com milhares de termos derrubaria o processo inteiro, e não só este pipeline.
const OPERATIONS: usize = 1000;
/// Até quantas vezes uma função pode aumentar um texto.
const GROWTH: u64 = 10_000;

/// Recusa um texto com operações demais. Precisa vir antes do leitor, que já monta a árvore.
pub(super) fn check_size(sql: &str) -> Result<()> {
    // Um erro de escrita aparece melhor na mensagem do leitor.
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else { return Ok(()) };
    let deepens = |token: &&Token| match token {
        Token::Word(w) => {
            use datafusion::sql::sqlparser::keywords::Keyword as K;
            matches!(
                w.keyword,
                K::AND
                    | K::OR
                    | K::NOT
                    | K::IS
                    | K::IN
                    | K::LIKE
                    | K::ILIKE
                    | K::SIMILAR
                    | K::BETWEEN
                    | K::AT
                    | K::COLLATE
                    | K::UNION
                    | K::EXCEPT
                    | K::INTERSECT
            )
        }
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::Whitespace(_)
        | Token::Comma
        | Token::Period
        | Token::LParen
        | Token::RParen
        | Token::RBracket => false,
        _ => true,
    };
    if tokens.iter().filter(deepens).count() <= OPERATIONS {
        return Ok(());
    }
    Err(Error::invalid(format!("A expressão tem mais de {OPERATIONS} operações."))
        .with_fix("Divida a conta em mais de uma etapa. Para comparar com uma lista, use coluna IN ('a', 'b')."))
}

fn parse(sql: &str) -> Result<ExprWithAlias> {
    check_size(sql)?;
    if sql.trim().is_empty() {
        return Err(Error::invalid("A expressão está vazia.").with_fix("Escreva uma expressão, como valor > 10."));
    }
    PLANNER.sql_to_expr_with_alias(sql, &Dialect::PostgreSQL).map_err(|e| plan_error(&e))
}

/// Uma expressão pronta para rodar sobre um esquema.
#[derive(Debug, Clone)]
pub struct Compiled {
    physical: Arc<dyn PhysicalExpr>,
    pub data_type: DataType,
    /// As colunas que ela lê.
    pub reads: Vec<String>,
}

impl Compiled {
    pub fn parse(sql: &str, schema: &SchemaRef) -> Result<Self> {
        let parsed = parse(sql)?;
        let schema = DFSchema::try_from(schema.as_ref().clone()).map_err(|e| plan_error(&e))?;
        let expr = PLANNER.create_logical_expr_from_sql_expr(parsed, &schema).map_err(|e| plan_error(&e))?;
        Self::from_expr(expr, &schema)
    }

    pub fn from_expr(expr: Expr, schema: &DFSchema) -> Result<Self> {
        refuse(&expr)?;
        if growth(&expr).is_none_or(|n| n > GROWTH) {
            return Err(Error::invalid(format!(
                "A expressão pode criar um texto mais de {GROWTH} vezes maior. O tamanho em repeat, lpad e rpad precisa \
                 ser um número escrito na expressão."
            ))
            .with_fix("Escreva um tamanho menor, como em lpad(codigo, 20, '0'), e use menos trocas dentro de outras."));
        }
        let expr = expr.unalias();
        let mut reads: Vec<String> = expr.column_refs().into_iter().map(|c| c.name.clone()).collect();
        reads.sort();
        let expr = checked_negation(expr, schema).map_err(|e| plan_error(&e))?;
        let physical = PLANNER.create_physical_expr(expr, schema).map_err(|e| plan_error(&e))?;
        // Por padrão, uma soma que passa do limite do inteiro dá a volta em silêncio. Aqui ela falha.
        let physical = physical
            .transform_up(|e| {
                let checked = e.downcast_ref::<BinaryExpr>().map(|b| {
                    let (left, right) = (b.left().clone(), b.right().clone());
                    Arc::new(BinaryExpr::new(left, *b.op(), right).with_fail_on_overflow(true)) as Arc<dyn PhysicalExpr>
                });
                Ok(checked.map_or_else(|| Transformed::no(e), Transformed::yes))
            })
            .data()
            .map_err(|e| plan_error(&e))?;
        let data_type = physical.data_type(schema.as_arrow()).map_err(|e| plan_error(&e))?;
        Ok(Self { physical, data_type, reads })
    }

    /// O valor de cada linha. Quando o lote falha, a função divide até achar as linhas culpadas.
    pub fn evaluate(&self, batch: &RecordBatch) -> Result<(ArrayRef, Failures)> {
        let mut failures = Vec::new();
        let mut parts = Vec::new();
        self.bisect(batch, 0, &mut parts, &mut failures)?;
        let array = match parts.len() {
            0 => new_null_array(&self.data_type, 0),
            1 => parts.remove(0),
            _ => concat(&parts.iter().map(AsRef::as_ref).collect::<Vec<&dyn Array>>())?,
        };
        Ok((array, failures))
    }

    fn bisect(
        &self,
        batch: &RecordBatch,
        offset: usize,
        parts: &mut Vec<ArrayRef>,
        failures: &mut Failures,
    ) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let reason = match self.physical.evaluate(batch).and_then(|v| v.into_array(rows)) {
            Ok(array) => {
                parts.push(array);
                return Ok(());
            }
            Err(e) => row_error(&e),
        };
        if rows == 1 {
            failures.push((offset, reason));
            parts.push(new_null_array(&self.data_type, 1));
            return Ok(());
        }
        let half = rows / 2;
        self.bisect(&batch.slice(0, half), offset, parts, failures)?;
        self.bisect(&batch.slice(half, rows - half), offset + half, parts, failures)
    }
}

/// `-x` também dá a volta no menor inteiro. `0 - x` falha como as outras contas.
fn checked_negation(expr: Expr, schema: &DFSchema) -> datafusion::common::Result<Expr> {
    expr.transform_up(|e| match e {
        Expr::Negative(inner) if inner.get_type(schema)?.is_integer() => {
            Ok(Transformed::yes(binary_expr(lit(0_i64), Operator::Minus, *inner)))
        }
        e => Ok(Transformed::no(e)),
    })
    .data()
}

/// Quantas vezes a expressão pode aumentar um texto, com uma função dentro da outra. Vazio: depende do registro.
fn growth(expr: &Expr) -> Option<u64> {
    let mut inner = Some(1);
    _ = expr.apply_children(|child| {
        inner = inner.zip(growth(child)).map(|(a, b)| a.max(b));
        Ok(TreeNodeRecursion::Continue)
    });
    let own = match expr {
        Expr::ScalarFunction(f) if matches!(f.name(), "repeat" | "lpad" | "rpad") => match f.args.get(1) {
            Some(Expr::Literal(size, _)) => size.to_string().parse::<u64>().ok()?.max(1),
            _ => return None,
        },
        // Uma troca dentro da outra multiplica: doze trocas de uma letra por dez passam de um terabyte.
        Expr::ScalarFunction(f) if matches!(f.name(), "replace" | "regexp_replace") => match f.args.get(2) {
            Some(Expr::Literal(to, _)) => u64::try_from(to.to_string().len()).ok()?.max(1),
            _ => 1,
        },
        _ => 1,
    };
    inner?.checked_mul(own)
}

/// Recusa o que não é linha a linha ou o que muda a cada tentativa.
fn refuse(expr: &Expr) -> Result<()> {
    let mut problem = None;
    _ = expr.apply(|e| {
        problem = match e {
            Expr::AggregateFunction(_) | Expr::GroupingSet(_) => Some("junta várias linhas"),
            Expr::WindowFunction(_) => Some("usa uma janela de linhas"),
            Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) | Expr::ScalarSubquery(_) => {
                Some("usa uma subconsulta")
            }
            Expr::Unnest(_) => Some("transforma uma linha em várias"),
            Expr::Placeholder(_) | Expr::ScalarVariable(..) => Some("usa um parâmetro ou uma variável"),
            Expr::ScalarFunction(f)
                if matches!(f.name(), "range" | "generate_series" | "array_repeat" | "array_resize") =>
            {
                Some("cria uma lista de qualquer tamanho, e ela pode ocupar a memória toda")
            }
            Expr::ScalarFunction(f) if matches!(f.name(), "now" | "current_date" | "current_time" | "today") => {
                Some("usa a hora atual, que muda a cada nova tentativa")
            }
            e if e.is_volatile_node() => Some("usa uma função que muda a cada nova tentativa"),
            _ => None,
        };
        Ok(if problem.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    match problem {
        None => Ok(()),
        Some(problem) => Err(Error::invalid(format!("A expressão {problem}.")).with_fix(
            "Use só contas e funções sobre as colunas da própria linha. Para a hora, use a etapa Adicionar metadados.",
        )),
    }
}

/// Um erro de quem escreveu a expressão. O texto do SQL é da pessoa, e não de um registro.
pub(super) fn plan_error(error: &DataFusionError) -> Error {
    let root = error.find_root();
    if let DataFusionError::SchemaError(e, _) = root {
        return match e.as_ref() {
            SchemaError::FieldNotFound { field, .. } => missing_column(&field.name),
            _ => Error::invalid("Duas colunas têm o mesmo nome.").with_fix("Dê outro nome com AS."),
        };
    }
    let text = root.strip_backtrace();
    let text = text.split_once("Did you mean").map_or(text.as_str(), |(before, _)| before);
    let text = text.rsplit_once("error: ").map_or(text, |(_, after)| after).trim().trim_end_matches('.');
    let message = if let Some(name) = text.split("Invalid function '").nth(1).and_then(|t| t.split('\'').next()) {
        format!("A função {name} não existe.")
    } else if matches!(root, DataFusionError::SQL(..)) {
        format!("A expressão não está completa ou tem um erro de escrita. Detalhe do leitor de SQL: {text}.")
    } else {
        format!("A expressão não é válida para estas colunas. Detalhe: {text}.")
    };
    Error::invalid(message).with_fix(FIX_EXPRESSION)
}

pub fn missing_column(name: &str) -> Error {
    Error::invalid(format!("A coluna {name} não existe neste ponto."))
        .with_fix("Confira o nome da coluna e a ordem das etapas.")
}

/// O motivo de uma linha. O erro do Arrow traz o valor, e por isso o texto dele nunca passa daqui.
fn row_error(error: &DataFusionError) -> String {
    let reason = match error.find_root() {
        DataFusionError::ArrowError(e, _) => match e.as_ref() {
            ArrowError::DivideByZero => "A conta divide por zero.",
            ArrowError::ArithmeticOverflow(_) => "O resultado da conta não cabe no tipo.",
            ArrowError::CastError(_) | ArrowError::ParseError(_) => "Um valor não converte para o tipo pedido.",
            ArrowError::InvalidArgumentError(m) if m.contains("too large") || m.contains("too small") => {
                "O resultado da conta não cabe no tipo."
            }
            _ => "A expressão não funciona com os valores desta linha.",
        },
        DataFusionError::Execution(m) if m == "o texto não é um JSON válido" => "O texto não é um JSON válido.",
        _ => "A expressão não funciona com os valores desta linha.",
    };
    reason.to_owned()
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{AsArray, Int64Array, StringArray},
        datatypes::{Field, Int64Type, Schema},
    };

    use super::*;

    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
            Field::new("Nome", DataType::Utf8, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![10, i64::MAX, 7, i64::MIN])),
            Arc::new(Int64Array::from(vec![2, 1, 0, 1])),
            Arc::new(StringArray::from(vec!["São", "x", "y", "529.982.247-25"])),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).expect("lote")
    }

    fn failing(sql: &str) -> Vec<usize> {
        let batch = batch();
        let compiled = Compiled::parse(sql, &batch.schema()).expect("compila");
        let (array, failures) = compiled.evaluate(&batch).expect("avalia");
        assert_eq!(array.len(), 4);
        failures.into_iter().map(|(r, _)| r).collect()
    }

    #[test]
    fn conta_que_falha_aponta_so_a_linha_culpada() {
        assert_eq!(failing("a / b"), vec![2]);
        assert_eq!(failing("a + b"), vec![1]);
        assert_eq!(failing("a * 2"), vec![1, 3]);
        assert_eq!(failing("-a"), vec![3]);
        assert_eq!(failing("CAST(\"Nome\" AS BIGINT)"), vec![0, 1, 2, 3]);
        assert_eq!(failing("b <> 0 AND a / b > 1"), Vec::<usize>::new());
        assert_eq!(failing("a / nullif(b, 0)"), Vec::<usize>::new());
    }

    #[test]
    fn o_nome_da_coluna_vale_como_a_origem_escreveu() {
        assert_eq!(failing("Nome = 'x'"), Vec::<usize>::new());
        let error = Compiled::parse("nome = 'x'", &batch().schema()).expect_err("não existe");
        assert!(error.message.contains("nome"), "{}", error.message);
    }

    #[test]
    fn o_que_nao_e_linha_a_linha_e_recusado() {
        for sql in [
            "sum(a)",
            "now()",
            "current_date",
            "random() > 0.5",
            "row_number() OVER ()",
            "a IN (SELECT 1)",
            "unnest([1,2])",
            "$1",
            "uuid()",
            "nada(a)",
            "a +",
            "a; DROP TABLE x",
        ] {
            let error = Compiled::parse(sql, &batch().schema()).expect_err(sql);
            assert_eq!(error.kind, pipedeck_core::ErrorKind::Invalid);
            assert!(error.fix.is_some(), "{sql}");
        }
    }

    #[test]
    fn uma_expressao_nao_consegue_derrubar_o_processo() {
        // Cada uma destas acabava com a pilha ou com a memória, e levava os outros pipelines junto.
        for sql in [
            vec!["a"; 20_000].join(" - "),
            vec!["a = 1"; 5_000].join(" OR "),
            "array_length(array_repeat(a, 10000000000000000))".into(),
            "array_length(array_resize(make_array(a), 10000000000000000))".into(),
            "array_length(range(0, 10000000000000000))".into(),
            "array_length(generate_series(a, 10000000000000000))".into(),
            "length(repeat(Nome, 2000000000))".into(),
            "length(repeat(Nome, a))".into(),
            "length(lpad(Nome, 2000000000, 'x'))".into(),
            "length(rpad(Nome, 2000000000, 'x'))".into(),
            "repeat(repeat(repeat(Nome, 9000), 9000), 9000)".into(),
            format!("{}Nome{}", "replace(".repeat(12), ", 'x', 'xxxxxxxxxx')".repeat(12)),
        ] {
            let start: String = sql.chars().take(60).collect();
            let error = Compiled::parse(&sql, &batch().schema()).expect_err(&start);
            assert!(error.fix.is_some(), "{start}");
        }
        // No limite, ela ainda cabe na pilha de uma thread do tokio, que é a desta thread de teste.
        let longest = format!("0 * b{}", " - 0".repeat(OPERATIONS - 1));
        assert_eq!(failing(&longest), Vec::<usize>::new());
        let clean = format!("{}Nome{} = 'x'", "replace(".repeat(12), ", '.', '')".repeat(12));
        assert_eq!(failing(&clean), Vec::<usize>::new());
        let list = (0..5000).map(|n| format!("'{n}'")).collect::<Vec<_>>().join(", ");
        assert_eq!(failing(&format!("Nome IN ({list})")), Vec::<usize>::new());
        assert_eq!(
            failing("lpad(Nome, 200, '0') || lpad(Nome, 200, '0') || lpad(Nome, 200, '0') = 'x'"),
            Vec::<usize>::new()
        );
        assert_eq!(failing("lpad(Nome, 20, '0') = repeat('x', 3)"), Vec::<usize>::new());
    }

    #[test]
    fn funcoes_brasileiras_funcionam_na_expressao() {
        let batch = batch();
        for (sql, want) in
            [("cpf_valido(Nome)", vec![3]), ("sem_acentos(Nome) = 'Sao'", vec![0]), ("so_digitos(Nome) <> ''", vec![3])]
        {
            let (array, _) = Compiled::parse(sql, &batch.schema()).expect(sql).evaluate(&batch).expect(sql);
            let rows: Vec<usize> = (0..4).filter(|i| array.as_boolean().value(*i)).collect();
            assert_eq!(rows, want, "{sql}");
        }
        let (array, _) =
            Compiled::parse("CAST(campo_json('{\"a\":[1,{\"b\":7}]}', 'a.1.b') AS BIGINT)", &batch.schema())
                .expect("json")
                .evaluate(&batch)
                .expect("json");
        assert_eq!(array.as_primitive::<Int64Type>().value(0), 7);
    }

    #[test]
    fn toda_funcao_sugerida_existe_e_o_exemplo_compila() {
        let columns = [
            "documento",
            "email",
            "telefone",
            "cidade",
            "preco",
            "cliente",
            "apelido",
            "nome",
            "codigo",
            "uf",
            "sobrenome",
            "cep",
            "placa",
        ];
        let mut fields: Vec<Field> = columns.iter().map(|c| Field::new(*c, DataType::Utf8, true)).collect();
        fields.extend(["total", "quantidade", "valor"].map(|c| Field::new(c, DataType::Int64, true)));
        fields.push(Field::new("criado_em", DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None), true));
        let schema: SchemaRef = Arc::new(Schema::new(fields.clone()));
        for spec in functions::specs() {
            let mut fields = fields.clone();
            if spec.name == "round" {
                fields[4] = Field::new("preco", DataType::Decimal128(10, 2), true);
            }
            let schema = if spec.name == "round" { Arc::new(Schema::new(fields)) } else { schema.clone() };
            assert!(Compiled::parse(&spec.example, &schema).is_ok(), "{}", spec.name);
        }
    }
}
